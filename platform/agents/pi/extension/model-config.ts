import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { ModelRuntime, type ProviderConfig, type ExtensionAPI } from "@earendil-works/pi-coding-agent";

export function turnLimits() {
    const number = (name: string) => process.env[name] === undefined ? undefined : Number(process.env[name]);
    return {
        stepLimit: number("XGOVERNOR_PI_MAX_TURNS"),
        commandTimeoutMs: number("XGOVERNOR_PI_COMMAND_TIMEOUT_MS"),
    };
}

export interface ModelConfig {
    provider: string;
    model: string;
    apiBase?: string;
    apiKey?: string;
    api?: "openai-completions" | "openai-responses" | "anthropic-messages";
    capabilities?: {
        reasoning?: boolean | null;
        input?: ("text" | "image")[] | null;
        context_window?: number | null;
        max_tokens?: number | null;
    } | null;
}
const apis = ["openai-completions", "openai-responses", "anthropic-messages"];

function validateConfig(parsed: unknown): ModelConfig {
    if (!parsed || typeof parsed !== "object") throw new Error("LLM configuration must be an object");
    const config = parsed as ModelConfig;
    if (typeof config.provider !== "string" || !config.provider.trim()) throw new Error("provider is required");
    if (typeof config.model !== "string" || !config.model.trim()) throw new Error("model is required");
    if (config.api != null && !apis.includes(config.api)) throw new Error("Unsupported model protocol");
    return config;
}

export function launchConfig(): ModelConfig | undefined {
    const file = process.env.XGOVERNOR_PI_LLM_CONFIG;
    if (!file) return undefined;
    const config = validateConfig(JSON.parse(readFileSync(file, "utf8")));
    // Rust deliberately persists env references without their resolved secret.
    config.apiKey ??= process.env.XGOVERNOR_PI_MODEL_API_KEY;
    return config;
}

// Resolve against the unmodified built-in catalogue, never against a previous
// turn's provider overrides or the minimal startup models.json bootstrap.
let catalog: ReturnType<typeof ModelRuntime.create> | undefined;
export class ModelNotFound extends Error {}

export async function resolveModelConfig(config: ModelConfig) {
    validateConfig(config);
    catalog ??= ModelRuntime.create({modelsPath:null, refreshOnCreate:false, allowModelNetwork:false});
    const builtin = (await catalog).getModel(config.provider, config.model);
    if (!config.apiBase && !builtin) throw new ModelNotFound("Model not found in Pi catalogue");
    if (!config.apiBase && config.api != null && config.api !== builtin?.api) {
        throw new Error("Protocol conflicts with built-in model; supply api_base for a custom endpoint");
    }
    const caps = config.capabilities;
    const contextWindow = caps?.context_window ?? builtin?.contextWindow;
    if (contextWindow === undefined) {
        throw new Error("Set context_window for models outside the Pi catalogue");
    }
    const model = {
        ...builtin,
        id: config.model,
        name: builtin?.name ?? config.model,
        api: config.apiBase ? (config.api ?? "openai-completions") : builtin!.api,
        baseUrl: config.apiBase ?? builtin!.baseUrl,
        reasoning: caps?.reasoning ?? builtin?.reasoning ?? false,
        input: caps?.input ?? builtin?.input ?? ["text" as const],
        cost: builtin?.cost ?? {input:0,output:0,cacheRead:0,cacheWrite:0},
        contextWindow,
        maxTokens: caps?.max_tokens ?? Math.min(builtin?.maxTokens ?? contextWindow, contextWindow),
    };
    if (!Array.isArray(model.input) || !model.input.length || model.input.some(input => input !== "text" && input !== "image")) {
        throw new Error("Model input must contain text or image");
    }
    if (typeof model.reasoning !== "boolean" || !Number.isInteger(model.contextWindow) || !Number.isInteger(model.maxTokens)
        || model.contextWindow <= 0 || model.maxTokens <= 0 || model.maxTokens > model.contextWindow) {
        throw new Error("Invalid model capabilities or token limits");
    }
    const provider: ProviderConfig = {
        baseUrl:model.baseUrl, api:model.api, models:[model],
        ...(config.apiKey ? {apiKey:config.apiKey} : config.apiBase ? {apiKey:"xgovernor-keyless"} : {}),
    };
    return {model,provider};
}

export async function registerModel(pi: ExtensionAPI, config: ModelConfig, persist = false) {
    const resolved = await resolveModelConfig(config);
    pi.registerProvider(config.provider, resolved.provider);
    if (persist && process.env.PI_CODING_AGENT_DIR) {
        const provider = {...resolved.provider, apiKey: config.apiKey || config.apiBase ? "${XGOVERNOR_PI_MODEL_API_KEY}" : undefined};
        writeFileSync(path.join(process.env.PI_CODING_AGENT_DIR,"models.json"),
            JSON.stringify({providers:{[config.provider]:provider}}), {mode:0o600});
    }
    return resolved.model;
}

export function applyOutputLimit(payload: unknown, api: string, limit: number | null | undefined) {
    if (typeof payload !== "object" || payload === null || Array.isArray(payload)) return payload;
    if (api === "anthropic-messages") {
        return limit == null ? payload : { ...payload, max_tokens: limit };
    }
    if (api !== "openai-completions" && api !== "openai-responses") return payload;
    const request = { ...payload } as Record<string, unknown>;
    for (const field of ["max_tokens", "max_completion_tokens", "max_output_tokens"]) {
        if (limit == null) {
            delete request[field];
        } else if (typeof request[field] === "number") {
            request[field] = limit;
        }
    }
    return request;
}

const modelErrorMessages = {
    llm_auth: "Model authentication failed",
    llm_model: "Model not found or unavailable",
    llm_timeout: "Model request timed out",
    llm_connection: "Model endpoint connection failed",
    llm_rate_limit: "Model endpoint rate limited",
    llm_unavailable: "Model endpoint unavailable",
    llm_config: "Invalid model protocol or capabilities",
    llm_provider: "Model provider request failed",
};

export type ModelErrorCode = keyof typeof modelErrorMessages;

export function safeModelError({status, fallback = "llm_provider"}: {
    status?: number;
    fallback?: ModelErrorCode;
}) {
    let code = fallback;
    if (status === 401 || status === 403) code = "llm_auth";
    else if (status === 404) code = "llm_model";
    else if (status === 429) code = "llm_rate_limit";
    else if (status !== undefined && status >= 500 && status <= 599) code = "llm_unavailable";
    return {code, message:modelErrorMessages[code]};
}
