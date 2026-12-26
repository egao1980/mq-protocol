# mq-protocol

Lispy **CLOS** message-queue protocol for [cl-stack](https://github.com/egao1980/cl-stack) — `publish` / `subscribe` / `unsubscribe` / `poll-messages` / `ack` / `nack` / `with-mq-transaction`.

Delivery semantics (at-least-once, …) are declared per backend via an `mq-capabilities` object and, when loaded, a `capability-protocol` **`:mq` catalogue**. Not a feature-flag blob.

| System | Role | Repo |
|--------|------|------|
| `mq-protocol` (`stack-mq`) | Protocol + colocated `in-memory-mq-backend` | this repo |
| `mq-protocol/capability` | `:mq` catalogue (`:publish` `:subscribe` `:ack` `:transaction` …) | this repo |
| `mq-backend-amqp` | Pure CL AMQP 0-9-1 framing (RabbitMQ) | [`egao1980/mq-backend-amqp`](https://github.com/egao1980/mq-backend-amqp) |
| `mq-backend-kafka` | librdkafka overlay skeleton | [`egao1980/mq-backend-kafka`](https://github.com/egao1980/mq-backend-kafka) |

```lisp
(asdf:load-system "mq-protocol")

(let ((b (stack-mq:make-in-memory-mq-backend)))
  (stack-mq:publish b "orders" (stack-mq:make-mq-message :payload "hi"))
  (let ((m (first (stack-mq:poll-messages b "orders"))))
    (stack-mq:ack b m)))

(asdf:load-system "mq-protocol/capability")
(let ((cat (stack-mq:make-mq-catalogue (stack-mq:make-in-memory-mq-backend))))
  (capability-protocol:capability-supported-p cat :publish)
  (capability-protocol:capability-supported-p cat :at-least-once))
```

| Role | GF / type |
|------|-----------|
| message | `mq-message` — key, octets payload, headers, delivery-tag / redelivered-p / exchange / topic |
| backend | `mq-backend`, `*mq-backend*` |
| push | `subscribe` (handler of one message) |
| end push | `unsubscribe` (the `mq-subscription` that `subscribe` returned; 0.3.0) → true, or `NIL` when it was not active. A backend without it signals `mq-error` (`use-value` / `retry`) |
| pull | `poll-messages` |
| settle | `ack` / `nack` (`:requeue`) |
| tx | `with-mq-transaction` — default methods signal `mq-error` (`use-value` / `retry`) |
| caps | `mq-backend-capabilities` → `mq-capabilities` |

In-memory backend: topics → FIFO queues, **at-least-once**, thread-safe (one bt2 lock; `poll-messages :timeout` waits on a condition variable). Queue semantics: a topic with subscribers hands each subscriber a copy and keeps nothing for `poll-messages`; a topic with none queues for poll; `nack :requeue t` puts the message back on the poll queue. After `unsubscribe` of the last subscriber the topic queues for poll again; messages already delivered can still be acked or nacked. String payloads are UTF-8 via `encoding-protocol` (`make-mq-message :encoding` for another charset). Missing backend → `mq-error` (`use-value`). Unknown nack → `mq-nack-error`.

## License

MIT — see [LICENSE](LICENSE).
