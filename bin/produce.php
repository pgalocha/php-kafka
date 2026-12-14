<?php
// bin/produce.php
declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require __DIR__ . '/env.php';

loadEnv(__DIR__ . '/../.env');

use App\Event\OrderCreatedEvent;
use App\Producer\OrderEventProducer;

$brokers = getenv('KAFKA_BROKERS') ?? 'localhost:9092';
$topic = getenv('KAFKA_TOPIC') ?? 'orders.events';

$producer = new OrderEventProducer($brokers, $topic);
$event = OrderCreatedEvent::create(
    orderId: $argv[1] ?? 'ord_1001',
    customerId: $argv[2] ?? 'cust_42',
    amountInCents: (int) ($argv[3] ?? 4999),
);

$producer->publishOrderCreated($event);
echo "[Producer] Publicado evento {$event->eventId} para encomenda {$event->orderId}\n";