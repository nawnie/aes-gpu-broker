"""Authenticated local messages; secrets and reservation tokens never travel in plaintext."""
import json
import secrets
import hmac
import hashlib
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


def challenge_proof(secret,nonce):
    return hmac.new(bytes.fromhex(secret),('challenge:'+nonce).encode('ascii'),hashlib.sha256).hexdigest()


def seal(secret, challenge, payload, direction):
    nonce=secrets.token_bytes(12)
    aad=(direction+':'+challenge).encode('ascii')
    raw=json.dumps(payload,separators=(',',':'),ensure_ascii=False).encode('utf-8')
    encrypted=AESGCM(bytes.fromhex(secret)).encrypt(nonce,raw,aad)
    return {'challenge':challenge,'nonce':nonce.hex(),'ciphertext':encrypted.hex()}


def open_message(secret, challenge, envelope, direction):
    if not isinstance(envelope,dict) or set(envelope)!={'challenge','nonce','ciphertext'} or envelope['challenge']!=challenge:
        raise ValueError('Invalid encrypted envelope')
    nonce=bytes.fromhex(envelope['nonce']);ciphertext=bytes.fromhex(envelope['ciphertext'])
    if len(nonce)!=12 or len(ciphertext)>8192:
        raise ValueError('Invalid encrypted message size')
    raw=AESGCM(bytes.fromhex(secret)).decrypt(nonce,ciphertext,(direction+':'+challenge).encode('ascii'))
    return json.loads(raw.decode('utf-8'))
