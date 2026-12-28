# Wire contract

One local project per service. All requests, including discovery, require `Authorization: Bearer TOKEN`. Obtain TOKEN from the peer-specific file outside the checkout. Never expose it to a model, copy it into examples or check it into a repository. The server accepts requests to loopback with Host set to 127.0.0.1 or localhost. Browser origins and chunked bodies are refused. POST fixed-length JSON up to 65,536 bytes. Use the packaged client or a trusted local HTTP client without proxies.

## A2A

Agent Link implements the text messaging subset of [A2A 1.0](https://a2a-protocol.org/latest/specification/) through the official Python SDK. Each peer has a separate base path. The agent card advertises its own JSON-RPC endpoint. Example for the reviewer address:

```http
GET /agents/reviewer/.well-known/agent-card.json HTTP/1.1
Host: 127.0.0.1:18736
Authorization: Bearer TOKEN
```

Send a JSON POST to the returned `supportedInterfaces[0].url` with the bearer credential, `Content-Type: application/json` and `A2A-Version: 1.0`.

```json
{
  "jsonrpc": "2.0",
  "method": "SendMessage",
  "id": 1,
  "params": {
    "message": {
      "role": "ROLE_USER",
      "messageId": "example-001",
      "parts": [{"text": "Please review the synthetic sample."}]
    }
  }
}
```

Read `result.message.metadata.deliveryId`. The response is a storage receipt. It does not attest to a human request, an agent response, a successful wakeup or permission to act. The authenticated peer is the sender. The role is a protocol field. Each request accepts one text part and an optional context ID. Use the local API for status, replies and domain-specific requests. No task execution, file parts, webhooks, streaming or A2A task lifecycle are advertised.

## Project API

All routes below accept POST. A body of `{}` is required even for empty parameters.

| Path | Sample JSON body | Result |
| --- | --- | --- |
| /v1/agents | `{}` | Configured addresses and caller identity |
| /v1/send | `{"to":["reviewer","checker"],"text":"Review sample","kind":"review","request_id":"job-31"}` | One delivery ID per recipient, in a single transaction |
| /v1/receive | `{"seconds":30,"after":0}` | Up to 50 pending messages in peer_data |
| /v1/send | `{"kind":"reply","reply_to":"DELIVERY_ID","text":"Done","request_id":"answer-31"}` | Reply to the original sender with the same context |
| /v1/receive | `{"reply_to":"DELIVERY_ID","seconds":30}` | Replies to this outgoing delivery, including acknowledged replies |
| /v1/ack | `{"id":"DELIVERY_ID"}` | First acknowledgment time, stable across retries |
| /v1/status | `{"id":"DELIVERY_ID"}` | Receipt available to sender or recipient only |

Set kind to message, review, vote or reply. Text is limited to 8,192 characters. Use the delivery ID for acknowledgments and replies. Use request_id for idempotent sends. Choose up to 128 ASCII letters, digits or characters from `_.:-`. A2A messageId shares the same sender-specific namespace. A repeat with identical content and destinations returns the original receipts. Changing the payload with the same key returns an error. The caller must retain the key across failures.

Waits are event driven. An idle HTTP request returns an empty page at the requested timeout, at most 60 seconds. Long-running adapters reconnect. Advance after to the highest processed seq for pagination. Leaving out after starts at the oldest pending message. An acknowledgment is durable and explicit. Handlers remain responsible for deduplicating their own effects after a crash. The service never interprets a peer's text as a shell command.
