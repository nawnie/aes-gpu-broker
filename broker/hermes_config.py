"""Prepare exact-origin Hermes endpoint changes without writing user configuration."""
from __future__ import annotations

from copy import deepcopy
from urllib.parse import urlsplit
import re
import json


def routed_config(data: dict, routes: dict[str, str]) -> tuple[dict, int]:
    """Rewrite only provider endpoint fields with an explicitly mapped exact origin.

    Config writes, backups, profile selection and managed-runtime integration are intentionally
    separate; callers must use Hermes' supported config writer on a complete validated mapping.
    """
    result = deepcopy(data)
    count = 0
    def visit(value):
        nonlocal count
        if isinstance(value, dict):
            for key, child in value.items():
                if key in ("base_url", "api") and isinstance(child, str):
                    parsed = urlsplit(child)
                    origin = f"{parsed.scheme}://{parsed.netloc}"
                    if (origin in routes and not parsed.username and not parsed.password
                            and parsed.path in ("", "/", "/v1", "/v1/")
                            and not parsed.query and not parsed.fragment):
                        value[key] = routes[origin].rstrip("/") + parsed.path
                        count += 1
                else:
                    visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)
    visit(result)
    return result, count


def route_managed_aliases(data: dict, proxy_url: str, key_env: str) -> tuple[dict, int]:
    """Prepare supported alias routes and stop Hermes' unmanaged auto-start.

    This pure transform does not save a configuration or change environment
    secrets. Direct, preconfigured aliases and non-llama providers are left
    intact. A caller must validate all remaining ingress before activating it.
    """
    parsed=urlsplit(proxy_url)
    if (parsed.scheme!='http' or parsed.hostname!='127.0.0.1' or not parsed.port
            or parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path.rstrip('/')!='/v1'):
        raise ValueError('Managed proxy must be an IPv4 loopback /v1 URL')
    if not isinstance(key_env,str) or not re.fullmatch(r'[A-Z][A-Z0-9_]{0,127}',key_env):
        raise ValueError('Invalid proxy key environment name')
    result=deepcopy(data)
    local=result.get('local_runtime')
    if not isinstance(local,dict):raise ValueError('Hermes local runtime configuration is missing')
    aliases=result.get('model_aliases')
    if not isinstance(aliases,dict):raise ValueError('Hermes model aliases are missing')
    def check_other_routes(value):
        if isinstance(value,dict):
            if value.get('provider')=='llamacpp' and str(value.get('base_url') or '').rstrip('/')!=proxy_url.rstrip('/'):
                raise ValueError('A non-alias llama route is not directed at the managed proxy')
            for child in value.values():check_other_routes(child)
        elif isinstance(value,list):
            for child in value:check_other_routes(child)
    for key,value in result.items():
        if key!='model_aliases':check_other_routes(value)
    count=0
    for value in aliases.values():
        if (isinstance(value,dict) and value.get('provider')=='llamacpp' and value.get('base_url')
                and str(value['base_url']).rstrip('/')!=proxy_url.rstrip('/')):
            raise ValueError('An existing llama alias targets another endpoint; preserving it')
        if (isinstance(value,dict) and value.get('provider')=='llamacpp'
                and not value.get('base_url')):
            if value.get('api_key') or value.get('key_env'):
                raise ValueError('Managed alias has an existing credential; preserving it')
            value['base_url']=proxy_url.rstrip('/')
            value['key_env']=key_env
            count+=1
    if not count:raise ValueError('No unmanaged llama aliases were found')
    local['enabled']=False
    return result,count


def render_routed_yaml(text: str, proxy_url: str, key_env: str) -> tuple[str, int]:
    """Prepare a narrowly edited Hermes YAML document, preserving unrelated text.

    Unsupported YAML layouts are refused. The result is parsed again and must
    equal the separately computed semantic transform before it can be used.
    This function does not write the original file or any credential.
    """
    import yaml
    if not isinstance(text,str):raise ValueError('Configuration must be text')
    if any(isinstance(token,(yaml.tokens.AnchorToken,yaml.tokens.AliasToken)) for token in yaml.scan(text)):
        raise ValueError('YAML anchors and aliases require manual review')
    document=yaml.compose(text)
    if not isinstance(document,yaml.MappingNode):raise ValueError('Configuration must be a mapping')
    def mapping(node):
        if not isinstance(node,yaml.MappingNode) or node.flow_style:raise ValueError('Expected a block mapping')
        pairs={}
        for key,value in node.value:
            if not isinstance(key,yaml.ScalarNode) or key.value in pairs:raise ValueError('Invalid or duplicate YAML key')
            pairs[key.value]=value
        return pairs
    top=mapping(document)
    original=yaml.safe_load(text)
    expected,count=route_managed_aliases(original,proxy_url,key_env)
    plugins=expected.get('plugins')
    if not isinstance(plugins,dict) or not isinstance(plugins.get('enabled'),list):
        raise ValueError('Plugin enabled list is missing')
    disabled=plugins.get('disabled',[])
    if not isinstance(disabled,list):raise ValueError('Plugin disabled list must be a list')
    if 'aes-gpu-queue' in disabled:raise ValueError('Plugin is explicitly disabled')
    if 'aes-gpu-queue' in plugins['enabled']:raise ValueError('Plugin is already enabled')
    plugins['enabled'].append('aes-gpu-queue')
    changes=[];newline='\r\n' if '\r\n' in text else '\n'
    def after_line(mark):
        pos=text.find('\n',mark.index)
        if pos<0:raise ValueError('A final newline is required')
        return pos+1
    aliases=mapping(top['model_aliases'])
    for name,value in original['model_aliases'].items():
        if not isinstance(value,dict) or value.get('provider')!='llamacpp' or value.get('base_url'):continue
        node=aliases[name];members=mapping(node)
        if not node.value or any(not isinstance(v,yaml.ScalarNode) or v.style in ('|','>') for _,v in node.value):
            raise ValueError('Alias must contain simple scalar fields')
        key,last=node.value[-1];indent=' '*key.start_mark.column
        changes.append((after_line(last.end_mark),after_line(last.end_mark),
                        indent+'base_url: '+json.dumps(proxy_url.rstrip('/'))+newline+indent+'key_env: '+key_env+newline))
    local=mapping(top['local_runtime']);enabled=local.get('enabled')
    if not isinstance(enabled,yaml.ScalarNode) or not isinstance(original['local_runtime'].get('enabled'),bool):
        raise ValueError('Local runtime enabled flag must be a scalar boolean')
    changes.append((enabled.start_mark.index,enabled.end_mark.index,'false'))
    plugin_nodes=mapping(top['plugins']);sequence=plugin_nodes.get('enabled')
    if not isinstance(sequence,yaml.SequenceNode) or sequence.flow_style or not sequence.value:
        raise ValueError('Enabled plugins must be a nonempty block list')
    last=sequence.value[-1]
    if not isinstance(last,yaml.ScalarNode) or last.style in ('|','>'):raise ValueError('Unsupported plugin entry')
    line_start=text.rfind('\n',0,last.start_mark.index)+1
    prefix=text[line_start:last.start_mark.index]
    match=re.fullmatch(r'(\s*)-\s+',prefix)
    if not match:raise ValueError('Unsupported plugin list indentation')
    pos=after_line(last.end_mark)
    changes.append((pos,pos,match.group(1)+'- aes-gpu-queue'+newline))
    result=text
    for start,end,replacement in sorted(changes,key=lambda c:c[0],reverse=True):
        result=result[:start]+replacement+result[end:]
    if yaml.safe_load(result)!=expected:raise ValueError('Rendered configuration does not match the validated changes')
    return result,count
