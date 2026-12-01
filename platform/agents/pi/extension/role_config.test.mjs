import assert from "node:assert/strict";
import { test } from "node:test";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import extension from "./index.ts";

test("role changes replace the prompt and tools and tighten the deployment turn limit", async () => {
    const dir=mkdtempSync(join(tmpdir(),"xgov-role-"));
    const config=join(dir,"role.json");
    const keys=["XGOVERNOR_BRIDGE_URL","XGOVERNOR_BRIDGE_TOKEN","XGOVERNOR_WORKSPACE_ROOT","XGOVERNOR_PI_ROLE_FILE","XGOVERNOR_PI_MAX_TURNS"];
    const previous=Object.fromEntries(keys.map(key=>[key,process.env[key]]));
    Object.assign(process.env,{XGOVERNOR_BRIDGE_URL:"http://127.0.0.1:1",XGOVERNOR_BRIDGE_TOKEN:"test",XGOVERNOR_WORKSPACE_ROOT:dir,XGOVERNOR_PI_ROLE_FILE:config,XGOVERNOR_PI_MAX_TURNS:"3"});
    writeFileSync(join(dir,"xgovernor-turn.json"),JSON.stringify({turn_id:"test-turn"}));
    try {
        const handlers=new Map();let active=[];let aborts=0;
        await extension({on:(name,fn)=>handlers.set(name,fn),registerCommand:()=>{},registerTool:()=>{},setActiveTools:names=>{active=names;}});
        writeFileSync(config,JSON.stringify({system_prompt:"selector",tools_enabled:false,max_turns:2}));
        assert.deepEqual(await handlers.get("before_agent_start")(),{systemPrompt:"selector"});
        assert.deepEqual(active,[]);
        assert.equal((await handlers.get("tool_call")({toolName:"read"})).block,true);
        const notices=[];
        const ctx={ui:{notify:value=>notices.push(JSON.parse(value))},abort:()=>{aborts++;}};
        await handlers.get("turn_start")({},ctx);await handlers.get("turn_start")({},ctx);assert.equal(aborts,0);
        await handlers.get("turn_start")({},ctx);assert.equal(aborts,1);
        assert.deepEqual(notices,[{type:"xgovernor_max_turns",turn_id:"test-turn"}]);
        writeFileSync(config,JSON.stringify({system_prompt:"solver-step",tools_enabled:true,max_turns:5}));
        assert.deepEqual(await handlers.get("before_agent_start")(),{systemPrompt:"solver-step"});
        assert.deepEqual(active,["read","write","edit","bash","ls","find","grep"]);
        assert.equal(await handlers.get("tool_call")({toolName:"read"}),undefined);
        await handlers.get("turn_start")({},ctx);assert.equal(aborts,1,"counter resets at prompt boundary");
        await handlers.get("turn_start")({},ctx);
        await handlers.get("turn_start")({},ctx);
        assert.equal(aborts,1);
        await handlers.get("turn_start")({},ctx);
        assert.equal(aborts,2,"deployment limit takes precedence over the larger role limit");
        for (const [tool_policy, expected] of [
            [{allow:["read","read","grep"],deny:["grep"]},["read"]],
            [{allow:[]},[]],
            [{deny:["bash","write","edit"]},["read","ls","find","grep"]],
        ]) {
            writeFileSync(config,JSON.stringify({tool_policy}));
            await handlers.get("before_agent_start")();
            assert.deepEqual(active,expected);
            assert.equal((await handlers.get("tool_call")({toolName:"bash"})).block,true);
            assert.equal((await handlers.get("tool_call")({toolName:"external_tool"})).block,true);
        }
        writeFileSync(config,JSON.stringify({tool_policy:{allow:["unknown"]}}));
        await assert.rejects(handlers.get("before_agent_start")(), /Unknown Pi bridge tool/);
    } finally { for (const key of keys) {if(previous[key]===undefined)delete process.env[key];else process.env[key]=previous[key];}rmSync(dir,{recursive:true,force:true}); }
});

test("workspace tools return complete output unless a deployment limit is set", async () => {
    const {createServer} = await import("node:http");
    const entries = Array.from({length: 1100}, (_, i) => "/workspace/item-" + String(i).padStart(4, "0"));
    const file = "first\n".repeat(2200) + "file-tail";
    const command = "x".repeat(1100000) + "command-tail";
    const server = createServer((request, response) => {
        const answer = {
            "/v1/read": {content_base64: Buffer.from(file).toString("base64")},
            "/v1/exec": {stdout_base64: Buffer.from(command).toString("base64"), stderr_base64: "", exit_code: 0, timed_out: false},
            "/v1/glob": {paths: entries},
            "/v1/grep": {entries},
        }[request.url];
        response.writeHead(200, {"Content-Type": "application/json"});
        response.end(JSON.stringify(answer));
    });
    await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
    const env = {
        XGOVERNOR_BRIDGE_URL: "http://127.0.0.1:" + server.address().port,
        XGOVERNOR_BRIDGE_TOKEN: "test-token",
        XGOVERNOR_WORKSPACE_ROOT: "/workspace",
        XGOVERNOR_PI_TOOL_LIMITS: "{}",
    };
    const previous = Object.fromEntries(Object.keys(env).map(key => [key, process.env[key]]));
    Object.assign(process.env, env);
    try {
        for (const limited of [false, true]) {
            if (limited) process.env.XGOVERNOR_PI_TOOL_LIMITS = JSON.stringify({
                read_lines: 2000, search_entries: 1000, tool_output_bytes: 1048576,
            });
            const tools = new Map();
            await extension({
                on: () => {}, registerCommand: () => {}, setActiveTools: () => {},
                registerTool: tool => tools.set(tool.name, tool),
            });
            const call = async (name, params) => (await tools.get(name).execute(name, params)).content[0].text;
            const read = await call("read", {path: "input"});
            const listing = await call("ls", {});
            const matches = await call("grep", {pattern: "item"});
            const terminal = await call("bash", {command: "produce large output", timeout: 0});
            if (limited) {
                assert.match(read, /read_lines=2000; actual=2201/);
                assert.match(listing, /search_entries=1000; actual=1100/);
                assert.match(matches, /next offset=1001/);
                assert.match(await call("grep", {pattern: "item", offset: 1001}), /item-1099$/);
                assert.match(terminal, /tool_output_bytes=1048576; actual=1100012; retained=\[0,1048576\)/);
            } else {
                assert.equal(read, file);
                assert.match(listing, /item-1099$/);
                assert.match(matches, /item-1099$/);
                assert.equal(terminal, command);
            }
        }
    } finally {
        server.closeAllConnections();
        await new Promise(resolve => server.close(resolve));
        for (const [key, value] of Object.entries(previous)) {
            if (value === undefined) delete process.env[key];
            else process.env[key] = value;
        }
    }
});
