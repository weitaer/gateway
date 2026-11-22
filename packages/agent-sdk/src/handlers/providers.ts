import { routeWrap, jsonOk } from "../http";
import { resolveContainerProvider } from "../providers/registry";
import { getConfig, readEnvOrSetting } from "../config/index";
import type { AvailabilityResult, ProviderName } from "../providers/types";

const LOCAL_PROVIDERS: ProviderName[] = ["docker", "apple-container", "podman"];
const CLOUD_PROVIDERS: ProviderName[] = ["sprites", "e2b", "vercel", "daytona", "fly", "modal", "gke-agent-sandbox", "lambda-microvm", "digitalocean-microvm"];

const CLOUD_KEY_MAP: Record<string, string> = {
  sprites: "SPRITE_TOKEN",
  e2b: "E2B_API_KEY",
  vercel: "VERCEL_TOKEN",
  daytona: "DAYTONA_API_KEY",
  fly: "FLY_API_TOKEN",
  modal: "MODAL_TOKEN_ID",
  "gke-agent-sandbox": "GKE_TOKEN",
  "lambda-microvm": "AWS_ACCESS_KEY_ID",
  "digitalocean-microvm": "DIGITALOCEAN_TOKEN",
};

async function checkLocalProvider(name: ProviderName): Promise<AvailabilityResult> {
  try {
    const provider = await resolveContainerProvider(name);
    if (provider.checkAvailability) {
      return await provider.checkAvailability();
    }
    return { available: true };
  } catch {
    return { available: false, message: `Provider "${name}" could not be loaded` };
  }
}

function checkCloudProvider(name: string): AvailabilityResult {
  const envVar = CLOUD_KEY_MAP[name];
  if (!envVar) return { available: true };

  // Check env first, then the settings table (quickstart/UI persist there).
  if (readEnvOrSetting(envVar)) return { available: true };
  if (name === "sprites") {
    const config = getConfig();
    if (config.spriteToken) return { available: true };
  }

  // Token not in env/settings — still available if provided via vault at session time.
  // Mark as available with a note, not as unavailable.
  return {
    available: true,
    message: `${envVar} not found in env or settings. Provide via vault_ids at session creation.`,
  };
}

export async function handleGetProviderStatus(request: Request): Promise<Response> {
  return routeWrap(request, async () => {
    const results: Record<string, AvailabilityResult> = {};

    const localChecks = LOCAL_PROVIDERS.map(async (name) => {
      results[name] = await checkLocalProvider(name);
    });

    for (const name of CLOUD_PROVIDERS) {
      results[name] = checkCloudProvider(name);
    }

    await Promise.allSettled(localChecks);

    return jsonOk({ data: results });
  });
}
