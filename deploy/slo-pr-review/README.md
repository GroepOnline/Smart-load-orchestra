# slo-pr-review — webhook-reviewer op Cloudflare Workers

Repo-webhook op `pull_request` → deze Worker → installatietoken van de
`chefgroep-bot` App → Workers AI → één sticky comment als `chefgroep-bot[bot]`.
Geen approval, label of merge; adviserend. Idempotent per head-SHA.

## Waarom deze vorm

De App-webhook van `chefgroep-bot` staat op een host zonder DNS en antwoordt
org-breed 502, en geen credential hier heeft `workflow`-scope voor
`.github/workflows/*`. Deze route gebruikt alleen repo-webhooks (API) + een
installatietoken uit de App-private-key; geen App Settings en geen PAT.

## Deploy

```bash
cd deploy/slo-pr-review
export CLOUDFLARE_API_TOKEN=…   # Workers Scripts:Edit + Workers AI
wrangler deploy
wrangler secret put WEBHOOK_SECRET
wrangler secret put APP_PRIVATE_KEY < chefgroep-bot.<datum>.private-key.pem
```

Webhook (eenmalig, API):

```bash
gh api -X POST repos/GroepOnline/Smart-load-orchestra/hooks \
  -f name=web -F active=true -f 'events[]=pull_request' \
  -f config[url]=https://slo-pr-review.<subdomain>.workers.dev/ \
  -f config[content_type]=json -f config[secret]="$WEBHOOK_SECRET"
```

`wrangler.toml` zet `REPO`, `APP_ID`, `INSTALLATION_ID` en `MODEL`
(standaard `@cf/qwen/qwen2.5-coder-32b-instruct`, ±436 neurons per review).
