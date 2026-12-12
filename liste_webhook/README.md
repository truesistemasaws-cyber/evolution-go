# liste_webhook

Serviço independente para receber todos os eventos webhook das instâncias EvolutionGo e disponibilizá-los aos agentes SDR. Esta pasta não importa nem modifica o código principal do projeto.

## Endpoints

- `GET /health` — verificação pública de saúde.
- `POST /webhook` — recebe o payload padrão, usando `instance` do JSON.
- `POST /webhook/{instance}` — recebe o evento e usa a instância da URL.
- `GET /events?instance=vendas&event=Message&limit=100` — histórico recente, do mais novo para o mais antigo.
- `GET /stream?instance=vendas&event=Message` — stream SSE em tempo real para agentes.

O receptor aceita qualquer tipo de evento presente ou futuro. O JSON original é preservado em `payload`, além dos campos normalizados `instance`, `event`, `data`, `id` e `receivedAt`.

## Executar

```bash
cp .env.example .env
set -a && . ./.env && set +a
go run .
```

Ou via Docker:

```bash
docker build -t liste-webhook .
docker run --rm -p 8080:8080 --env-file .env liste-webhook
```

## Configurar a EvolutionGo

Para um webhook global, configure:

```env
WEBHOOK_URL=https://SEU-DOMINIO/webhook
```

Para identificar pela URL de cada instância, use ao conectar a instância:

```json
{
  "webhookUrl": "https://SEU-DOMINIO/webhook/vendas",
  "subscribe": ["ALL"]
}
```

A EvolutionGo atual não envia um header secreto automaticamente. Para produção, a opção recomendada é colocar o segredo na URL por instância atrás de um gateway, ou deixar `WEBHOOK_TOKEN` vazio e restringir a entrada por rede/gateway. Se um proxy adicionar `X-Webhook-Token`, defina `WEBHOOK_TOKEN` e o serviço fará a validação.

## Consumo por agente SDR

Histórico:

```bash
curl -H "X-API-Key: $CONSUMER_API_KEY" \
  "http://localhost:8080/events?instance=vendas&event=Message"
```

Tempo real via SSE:

```bash
curl -N -H "Authorization: Bearer $CONSUMER_API_KEY" \
  "http://localhost:8080/stream?instance=vendas"
```

Cada conexão pode filtrar por `instance` e/ou `event`. Sem filtros, recebe todas as instâncias e todos os eventos.

## Persistência

Por padrão o serviço mantém os últimos eventos em memória. Defina `EVENTS_FILE=/data/events.jsonl` e monte um volume persistente para sobreviver a reinícios. O arquivo é JSON Lines e pode ser ingerido posteriormente por banco, fila ou pipeline de IA.

Na Railway, o volume é montado com propriedade de `root`; por isso a imagem executa o binário com o usuário padrão do container para conseguir gravar em `/data`.

Em múltiplas réplicas, use apenas uma réplica com arquivo local. Para escalar horizontalmente, o próximo passo é trocar o armazenamento por PostgreSQL/Redis ou publicar os eventos em uma fila.
