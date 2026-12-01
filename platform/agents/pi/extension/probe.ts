import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { launchConfig, ModelNotFound, registerModel, safeModelError, type ModelErrorCode } from "./model-config.ts";

export default async function (pi: ExtensionAPI) {
    let config: ReturnType<typeof launchConfig>;
    let setupError: ModelErrorCode | undefined;
    try {
        config = launchConfig();
        if (config) await registerModel(pi, config);
    } catch (error) {
        setupError = error instanceof ModelNotFound ? "llm_model" : "llm_config";
    }
    pi.on("session_start", async (_event, ctx) => {
        const fail = (facts: Parameters<typeof safeModelError>[0]) => {
            ctx.ui.notify(JSON.stringify({type:"xgovernor_probe",success:false,...safeModelError(facts)}), "error");
        };
        if (setupError || !config) return fail({fallback:setupError ?? "llm_config"});
        const model = ctx.modelRegistry.find(config.provider,config.model);
        if (!model) return fail({fallback:"llm_model"});

        const signal = AbortSignal.timeout(60000);
        let status: number | undefined;
        let transportFailed = false;
        const facts = () => ({
            status,
            fallback: signal.aborted ? "llm_timeout" as const : transportFailed ? "llm_connection" as const : undefined,
        });
        try {
            const result = await ctx.modelRegistry.complete(model, {
                messages:[{role:"user",content:"Reply OK.",timestamp:Date.now()}],
            }, {
                maxTokens:Math.min(16,model.maxTokens),signal,maxRetries:0,
                // Capture the status before the native provider flattens errors into a completion message.
                fetch: async (input, init) => {
                    try {
                        const response = await fetch(input, init);
                        status = response.status;
                        return response;
                    } catch (error) {
                        transportFailed = true;
                        throw error;
                    }
                },
            });
            if (result.stopReason === "error" || result.stopReason === "aborted") return fail(facts());
            ctx.ui.notify(JSON.stringify({type:"xgovernor_probe",success:true}), "info");
        } catch {
            fail(facts());
        }
    });
}
