<?php

declare(strict_types=1);

namespace App\Consumer;

use App\Event\OrderCreatedEvent;
use App\Idempotency\ProcessedEventStore;
use App\Producer\OrderEventProducer;
use DateTimeImmutable;
use RdKafka\Conf;
use RdKafka\KafkaConsumer;
use RdKafka\Message;
use RuntimeException;
use Throwable;

final class OrderEventConsumer
{
    private KafkaConsumer $consumer;
    private bool $shouldStop = false;

    public function __construct(
        string $brokers,
        string $groupId,
        private readonly string $topicName,
        private readonly ProcessedEventStore $processedStore,
        private readonly ?OrderEventProducer $dlqProducer = null,
        private readonly string $dlqTopic = 'orders.events.dlq',
        private readonly int $maxRetries = 3,
        private readonly int $baseDelayMs = 200,
    ) {
        $conf = new Conf();
        $conf->set('metadata.broker.list', $brokers);
        $conf->set('group.id', $groupId);
        $conf->set('auto.offset.reset', 'earliest');
        $conf->set('enable.auto.commit', 'false');

        $this->consumer = new KafkaConsumer($conf);
    }

    public function stop(): void
    {
        $this->shouldStop = true;
    }

    public function run(): void
    {
        $this->consumer->subscribe([$this->topicName]);
        echo "[Consumer] A aguardar eventos no tópico '{$this->topicName}'...\n";

        while (!$this->shouldStop) {
            $message = $this->consumer->consume(2_000);

            if ($message === null) {
                continue;
            }

            match ($message->err) {
                \RD_KAFKA_RESP_ERR_NO_ERROR => $this->handleMessage($message),
                \RD_KAFKA_RESP_ERR__PARTITION_EOF,
                \RD_KAFKA_RESP_ERR__TIMED_OUT => null,
                default => fwrite(STDERR, "[Consumer] Erro Kafka: {$message->errstr()}\n"),
            };
        }

        $this->consumer->close();
        echo "[Consumer] Encerrado com segurança.\n";
    }

    private function handleMessage(Message $message): void
    {
        $rawPayload = (string) $message->payload;
        $partition = (int) ($message->partition ?? 0);
        $offset = (int) ($message->offset ?? 0);
        $event = null;

        try {
            $event = OrderCreatedEvent::fromJson($rawPayload);

            if ($this->processedStore->hasProcessed($event->eventId)) {
                echo "[Consumer] Evento duplicado ignorado: {$event->eventId}\n";
                $this->consumer->commitAsync();
                return;
            }

            $this->processOrderWithRetry($event, $partition, $offset);

            $this->processedStore->markAsProcessed($event->eventId);
            $this->consumer->commitAsync();
        } catch (Throwable $e) {
            $eventId = $event?->eventId ?? 'unknown';
            $key = $event?->orderId ?? (string) ($message->key ?? 'unknown');

            fwrite(
                STDERR,
                sprintf(
                    "[Consumer] Esgotadas tentativas no evento %s (partição %d, offset %d): %s\n",
                    $eventId,
                    $partition,
                    $offset,
                    $e->getMessage(),
                ),
            );

            if ($this->dlqProducer !== null) {
                try {
                    $this->dlqProducer->publishToDlq(
                        key: $key,
                        originalPayload: $rawPayload,
                        dlqMeta: [
                            'event_id' => $eventId,
                            'source_topic' => $this->topicName,
                            'partition' => $partition,
                            'offset' => $offset,
                            'max_retries' => $this->maxRetries,
                            'error' => $e->getMessage(),
                            'failed_at' => (new DateTimeImmutable())->format(DateTimeImmutable::ATOM),
                        ],
                        dlqTopic: $this->dlqTopic,
                    );
                    echo "[Consumer] Enviado para DLQ '{$this->dlqTopic}' (evento {$eventId})\n";
                } catch (Throwable $dlqError) {
                    // Se nem a DLQ responder, não commita o offset para não perder a mensagem
                    fwrite(STDERR, "[Consumer] Falha crítica ao publicar na DLQ: {$dlqError->getMessage()}\n");
                    $this->shouldStop = true;
                    return;
                }
            }

            $this->consumer->commitAsync();
        }
    }

    private function processOrderWithRetry(OrderCreatedEvent $event, int $partition, int $offset): void
    {
        $attempt = 0;

        while (true) {
            $attempt++;
            try {
                $this->processOrder($event, $partition, $offset);
                return;
            } catch (Throwable $e) {
                if ($attempt > $this->maxRetries) {
                    throw $e;
                }

                // Backoff exponencial: 200ms, 400ms, 800ms...
                $delayMs = $this->baseDelayMs * (2 ** ($attempt - 1));
                fwrite(
                    STDERR,
                    sprintf(
                        "[Consumer] Falha no evento %s (tentativa %d/%d): %s. Backoff %dms...\n",
                        $event->eventId,
                        $attempt,
                        $this->maxRetries,
                        $e->getMessage(),
                        $delayMs,
                    ),
                );
                usleep($delayMs * 1_000);
            }
        }
    }

    private function processOrder(OrderCreatedEvent $event, int $partition, int $offset): void
    {
        if ($event->amountInCents >= 90_000 || $event->customerId === 'fail_me') {
            throw new RuntimeException("Falha simulada ao processar encomenda {$event->orderId}");
        }

        echo sprintf(
            "[Consumer] Processada encomenda %s (cliente %s, valor %d cêntimos) [partição %d, offset %d]\n",
            $event->orderId,
            $event->customerId,
            $event->amountInCents,
            $partition,
            $offset,
        );
    }
}