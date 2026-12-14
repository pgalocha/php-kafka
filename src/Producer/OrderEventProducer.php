<?php

declare(strict_types=1);

namespace App\Producer;

use App\Event\OrderCreatedEvent;
use JsonException;
use RdKafka\Conf;
use RdKafka\Producer;
use RuntimeException;

final class OrderEventProducer
{
    private Producer $producer;

    public function __construct(
        string $brokers,
        private readonly string $topicName,
    ) {
        $conf = new Conf();
        $conf->set('metadata.broker.list', $brokers);
        $conf->set('acks', 'all');
        $conf->set('enable.idempotence', 'true');

        $this->producer = new Producer($conf);
    }

    /** @throws JsonException */
    public function publishOrderCreated(OrderCreatedEvent $event): void
    {
        $this->publishRaw(
            targetTopic: $this->topicName,
            key: $event->orderId,
            payload: $event->toJson(),
        );
    }

    /**
     * @param array<string, mixed> $dlqMeta
     * @throws JsonException
     */
    public function publishToDlq(
        string $key,
        string $originalPayload,
        array $dlqMeta,
        string $dlqTopic = 'orders.events.dlq',
    ): void {
        $envelope = json_encode([
            'dlq_metadata' => $dlqMeta,
            'original_payload' => $originalPayload,
        ], JSON_THROW_ON_ERROR);

        $this->publishRaw(
            targetTopic: $dlqTopic,
            key: $key,
            payload: $envelope,
        );
    }

    public function publishRaw(string $targetTopic, string $key, string $payload): void
    {
        $topic = $this->producer->newTopic($targetTopic);

        $topic->produce(
            partition: \RD_KAFKA_PARTITION_UA,
            msgflags: 0,
            payload: $payload,
            key: $key,
        );

        $this->producer->poll(0);

        $flushResult = $this->producer->flush(10_000);
        if ($flushResult !== \RD_KAFKA_RESP_ERR_NO_ERROR) {
            throw new RuntimeException("Falha ao fazer flush ao Kafka no tópico '{$targetTopic}' (código: {$flushResult})");
        }
    }
}