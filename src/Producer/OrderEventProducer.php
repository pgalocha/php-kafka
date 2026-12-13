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
        $topic = $this->producer->newTopic($this->topicName);

        // Passar $event->orderId como chave garante que eventos da mesma encomenda vão para a mesma partição
        $topic->produce(
            partition: RD_KAFKA_PARTITION_UA,
            msgflags: 0,
            payload: $event->toJson(),
            key: $event->orderId,
        );

        // Drena eventos de entrega/erros internos
        $this->producer->poll(0);

        // Garante que as mensagens em buffer saem antes de terminar o script/pedido
        $flushResult = $this->producer->flush(10_000);
        if ($flushResult !== RD_KAFKA_RESP_ERR_NO_ERROR) {
            throw new RuntimeException("Falha ao fazer flush ao Kafka (código: {$flushResult})");
        }
    }
}