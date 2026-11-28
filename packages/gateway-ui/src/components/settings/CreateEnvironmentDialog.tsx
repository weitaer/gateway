import { useEffect, useState } from "react";
import { Dialog, DialogContent, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectGroup, SelectItem, SelectLabel, SelectTrigger, SelectValue } from "@/components/ui/select";
import { useCreateEnvironment } from "@/hooks/use-environments";
import { LOCAL_PROVIDERS, CLOUD_PROVIDERS, PROVIDER_TOKENS } from "@/lib/constants";
import { api } from "@/lib/api-client";
import { toast } from "sonner";

const TOKEN_TO_SETTING: Record<string, string> = {
  SPRITE_TOKEN: "sprite_token",
  E2B_API_KEY: "e2b_api_key",
  VERCEL_TOKEN: "vercel_token",
  DAYTONA_API_KEY: "daytona_api_key",
  FLY_API_TOKEN: "fly_api_token",
  MODAL_TOKEN_ID: "modal_token_id",
  GKE_TOKEN: "gke_token",
  AWS_ACCESS_KEY_ID: "aws_access_key_id",
  DIGITALOCEAN_TOKEN: "digitalocean_token",
};

interface ExtraField {
  settingKey: string;
  label: string;
  placeholder: string;
}

/**
 * Provider config that isn't a single credential and therefore isn't in
 * PROVIDER_TOKENS. These are written to /v1/settings (non-secret).
 */
const PROVIDER_EXTRA_FIELDS: Record<string, ExtraField[]> = {
  "digitalocean-microvm": [
    {
      settingKey: "digitalocean_microvm_image",
      label: "MicroVM Image",
      placeholder: "ghcr.io/acme/sandbox:latest (linux/amd64, long-running CMD)",
    },
  ],
  "lambda-microvm": [
    {
      settingKey: "aws_secret_access_key",
      label: "AWS Secret Access Key",
      placeholder: "AWS secret access key",
    },
    {
      settingKey: "lambda_microvm_snapshot",
      label: "Lambda MicroVM Snapshot",
      placeholder: "snap-... or ARN",
    },
  ],
  "gke-agent-sandbox": [
    {
      settingKey: "gke_api_server",
      label: "GKE API Server",
      placeholder: "https://...",
    },
  ],
};

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

export function CreateEnvironmentDialog({ open, onOpenChange }: Props) {
  const create = useCreateEnvironment();
  const [name, setName] = useState("");
  const [provider, setProvider] = useState("docker");
  const [token, setToken] = useState("");
  const [extraValues, setExtraValues] = useState<Record<string, string>>({});

  const tokenInfo = PROVIDER_TOKENS[provider];
  const needsToken = !!tokenInfo;
  const extraFields = PROVIDER_EXTRA_FIELDS[provider] ?? [];

  // Prefill non-secret provider settings (image, snapshot, API server) so
  // they don't have to be re-entered for every environment.
  useEffect(() => {
    setExtraValues({});
    if (extraFields.length === 0) return;
    let cancelled = false;
    (async () => {
      for (const field of extraFields) {
        try {
          const data = await api<{ value?: string | null }>(`/settings/${field.settingKey}`);
          if (!cancelled) {
            setExtraValues((prev) => ({ ...prev, [field.settingKey]: data.value ?? "" }));
          }
        } catch {
          // Not configured yet — leave blank.
        }
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [provider]);

  async function handleCreate() {
    if (!name.trim()) return;
    try {
      if (needsToken && token.trim()) {
        const settingKey = TOKEN_TO_SETTING[tokenInfo.key];
        if (settingKey) {
          await api("/settings", { method: "PUT", body: JSON.stringify({ key: settingKey, value: token.trim() }) });
        }
      }
      for (const field of extraFields) {
        const value = extraValues[field.settingKey]?.trim();
        if (value) {
          await api("/settings", { method: "PUT", body: JSON.stringify({ key: field.settingKey, value }) });
        }
      }
      await create.mutateAsync({ name: name.trim(), config: { provider } });
      setName("");
      setToken("");
      setExtraValues({});
      toast.success("Environment created");
      onOpenChange(false);
    } catch (err: unknown) {
      const apiErr = err as { body?: { error?: { message?: string } } };
      const msg = apiErr?.body?.error?.message || (err instanceof Error ? err.message : "Failed to create");
      toast.error(msg);
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Add environment</DialogTitle>
        </DialogHeader>
        <div className="flex flex-col gap-4 pt-2">
          <div className="flex flex-col gap-1.5">
            <Label className="text-xs text-muted-foreground">Name</Label>
            <Input placeholder="my-env" value={name} onChange={(e) => setName(e.target.value)} className="w-full text-foreground" />
          </div>
          <div className="flex flex-col gap-1.5">
            <Label className="text-xs text-muted-foreground">Provider</Label>
            <Select value={provider} onValueChange={(v: string | null) => { if (v) { setProvider(v); setToken(""); } }}>
              <SelectTrigger className="w-full text-foreground"><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectGroup>
                  <SelectLabel>Local</SelectLabel>
                  {LOCAL_PROVIDERS.map((p) => <SelectItem key={p} value={p}>{p}</SelectItem>)}
                </SelectGroup>
                <SelectGroup>
                  <SelectLabel>Cloud</SelectLabel>
                  {CLOUD_PROVIDERS.map((p) => <SelectItem key={p} value={p}>{p}</SelectItem>)}
                </SelectGroup>
              </SelectContent>
            </Select>
          </div>
          {needsToken && (
            <div className="flex flex-col gap-1.5">
              <Label className="text-xs text-muted-foreground">{tokenInfo.label}</Label>
              <Input type="password" placeholder={tokenInfo.placeholder} value={token} onChange={(e) => setToken(e.target.value)} className="w-full font-mono text-foreground" />
              <p className="text-xs text-muted-foreground/60">Saved to server settings for provider access.</p>
            </div>
          )}
          {extraFields.map((field) => (
            <div key={field.settingKey} className="flex flex-col gap-1.5">
              <Label className="text-xs text-muted-foreground">{field.label}</Label>
              <Input
                placeholder={field.placeholder}
                value={extraValues[field.settingKey] ?? ""}
                onChange={(e) =>
                  setExtraValues((prev) => ({ ...prev, [field.settingKey]: e.target.value }))
                }
                className="w-full font-mono text-foreground"
              />
              <p className="text-xs text-muted-foreground/60">
                Saved to server settings. Required unless already set in .env.
              </p>
            </div>
          ))}
          <div className="flex justify-end gap-2 pt-2">
            <Button variant="ghost" onClick={() => onOpenChange(false)}>Cancel</Button>
            <Button className="bg-cta-gradient text-black hover:opacity-90" onClick={handleCreate} disabled={!name.trim() || create.isPending}>Create</Button>
          </div>
        </div>
      </DialogContent>
    </Dialog>
  );
}
