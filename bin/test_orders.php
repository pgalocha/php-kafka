<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require __DIR__ . '/env.php';

loadEnv(__DIR__ . '/../.env');

use App\Event\OrderCreatedEvent;
use App\Producer\OrderEventProducer;

$brokers = getenv('KAFKA_BROKERS') ?: 'localhost:9092';
$topic = getenv('KAFKA_TOPIC') ?: 'orders.events';

echo "[Test Orders] Brokers: {$brokers} | Topic: {$topic}\n";

$producer = new OrderEventProducer($brokers, $topic);

$firstOrderEvent = OrderCreatedEvent::create(
    orderId: 'ord_2001',
    customerId: 'cust_10',
    amountInCents: 7500,
);

$secondOrderEvent = OrderCreatedEvent::create(
    orderId: 'ord_2002',
    customerId: 'cust_11',
    amountInCents: 19900,
);

$followUpSameOrderEvent = OrderCreatedEvent::create(
    orderId: 'ord_2001',
    customerId: 'cust_10',
    amountInCents: 2500,
);

foreach ([$firstOrderEvent, $secondOrderEvent, $followUpSameOrderEvent] as $event) {
    $producer->publishOrderCreated($event);
    echo sprintf(
        "[Producer] Publicado orderId=%s customerId=%s amount=%d eventId=%s\n",
        $event->orderId,
        $event->customerId,
        $event->amountInCents,
        $event->eventId,
    );
    usleep(300_000);
}

// Reenvio intencional do mesmo evento (mesmo eventId) para testar idempotência no consumidor
$producer->publishOrderCreated($firstOrderEvent);
echo sprintf(
    "[Producer] Reenviado DUPLICADO orderId=%s eventId=%s\n",
    $firstOrderEvent->orderId,
    $firstOrderEvent->eventId,
);

echo "[Test Orders] Concluído.\n";