import { readFileSync, writeFileSync } from 'node:fs';
import { inspect, isDeepStrictEqual } from 'node:util';

export default {
  id: 'xg-go.entry-check',
  async setup(ctx) {
    let started = false;
    const timer = setInterval(async () => {
      if (started) return;
      const tools = await ctx.tool.list();
      if (!tools.some(t => t.id === 'xg-go_xg_go_command')) return;
      started = true;
      clearInterval(timer);
      const directory = process.env.XG_GO_ENTRY_DIRECTORY;
      const transcript = [];
      try {
        const session = await ctx.session.create({ title: 'xg-go task delivery', permissions: [{ action: '*', resource: '*', effect: 'allow' }] });
        async function call(name, input) {
          const tool = tools.find(t => t.id === 'xg-go_' + name);
          const output = await tool.execute(input, { sessionID: session.id, messageID: 'msg_entry', id: 'call_entry', agent: 'build', signal: new AbortController().signal, progress: () => {} });
          if (name !== 'xg_go_command') transcript.push({ name, input, output });
          writeFileSync(directory + '/transcript.json', JSON.stringify(transcript));
          const value = output.output ?? output;
          if (value.structuredContent) return value.structuredContent.result ?? value.structuredContent;
          const content = value.content ?? output.content;
          if (content) return JSON.parse(content.find(c => c.type === 'text').text);
          return typeof value === 'string' ? JSON.parse(value) : value;
        }
        const { goal, algorithm, expected_manifest, ...fields } = JSON.parse(readFileSync(process.env.XG_GO_ENTRY_REQUEST, 'utf8'));
        if (fields.config.network_policy !== 'offline' || fields.code_source.kind !== 'local_repository' ||
            expected_manifest?.target?.provider !== 'e2b' || !fields.start_key) throw Error('Expected an approved offline E2B upload');
        const command = algorithm === undefined ? goal : '--algorithm ' + algorithm + ' ' + goal;
        const preview = await call('xg_go_command', { ...fields, command });
        if (preview.status !== 'confirmation_required' || !preview.confirm_token ||
            !isDeepStrictEqual(preview.workspace?.manifest, expected_manifest))
          throw Error('Review the upload manifest before starting');
        const start = await call('xg_go_command', { ...fields, command: command + ' --confirm ' + preview.confirm_token });
        if (!start.run_id) throw Error('Expected a run ID');
        const deadline = Date.now() + Number(process.env.XG_GO_E2E_TIMEOUT ?? 3000) * 1000;
        while (Date.now() < deadline) {
          await call('run_status', { run_id: start.run_id, after_sequence: 0, limit: 1000 });
          const result = await call('run_result', { run_id: start.run_id });
          if (['completed', 'cancelled', 'failed', 'interrupted'].includes(result.run.status)) {
            writeFileSync(directory + '/result.json', JSON.stringify(result));
            return;
          }
          await new Promise(resolve => setTimeout(resolve, 5000));
        }
        throw Error('Task did not terminate');
      } catch (error) {
        writeFileSync(directory + '/failure.txt', inspect(error, { depth: 8 }));
      }
    }, 1000);
    return () => clearInterval(timer);
  },
};
