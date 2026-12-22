import { app } from '../../scripts/app.js';
import { api } from '../../scripts/api.js';

app.registerExtension({
  name: 'AES.GPUQueue',
  setup() {
    let dispose = () => {};
    app.extensionManager.registerSidebarTab({
      id: 'aes-gpu-queue', icon: 'pi pi-list', title: 'AES GPU Queue',
      tooltip: 'ComfyUI workflows and Hermes GPU requests', type: 'custom',
      render(element) {
        dispose();
        const title = document.createElement('h3');
        title.textContent = 'AES GPU Queue';
        const content = document.createElement('div');
        element.append(title, content);
        let stopped = false;
        async function refresh() {
          try {
            const response = await api.fetchApi('/aes-gpu/queue');
            if (!response.ok) throw new Error('Queue unavailable');
            const queue = await response.json();
            if (stopped) return;
            content.replaceChildren();
            const add = (label) => { const row = document.createElement('p'); row.textContent = label; content.append(row); };
            for (const job of queue.running || []) add(`${job.kind === 'comfy' ? 'ComfyUI' : 'Hermes'} running: ${job.id.slice(0, 8)}`);
            for (const [index, job] of (queue.pending || []).entries()) {
              const row = document.createElement('p');
              const label = document.createElement('span');
              label.textContent = `${index + 1}. ${job.kind === 'comfy' ? 'ComfyUI' : 'Hermes'} waiting: ${job.id.slice(0, 8)} `;
              const cancel = document.createElement('button');
              cancel.textContent = 'Cancel';
              cancel.onclick = async () => {
                cancel.disabled = true;
                try {
                  const result = await api.fetchApi('/aes-gpu/queue/cancel', {
                    method: 'POST', headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({kind: job.kind, id: job.id})
                  });
                  if (!result.ok || !(await result.json()).cancelled) throw new Error('Job already started');
                  await refresh();
                } catch (_) { label.textContent = 'Could not cancel; job may have started. '; cancel.disabled = false; }
              };
              row.append(label, cancel); content.append(row);
            }
            if (!content.children.length) add('No queued work');
          } catch (_) {
            if (!stopped) content.textContent = 'GPU broker unavailable';
          }
        }
        refresh();
        const timer = setInterval(refresh, 3000);
        dispose = () => { stopped = true; clearInterval(timer); };
      },
      destroy() { dispose(); }
    });
  }
});
