<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';
require __DIR__ . '/env.php';

loadEnv(__DIR__ . '/../.env');

use App\Consumer\OrderEventConsumer;
use App\Idempotency\ProcessedEventStore;
use App\Producer\OrderEventProducer;

$brokers = getenv('KAFKA_BROKERS') ?: 'localhost:9092';
$topic = getenv('KAFKA_TOPIC') ?: 'orders.events';
$groupId = getenv('KAFKA_GROUP_ID') ?: 'order-notifications-consumer';
$dlqTopic = getenv('KAFKA_DLQ_TOPIC') ?: 'orders.events.dlq';

$consumer = new OrderEventConsumer(
    brokers: $brokers,
    groupId: $groupId,
    topicName: $topic,
    processedStore: new ProcessedEventStore(),
    dlqProducer: new OrderEventProducer($brokers, $topic),
    dlqTopic: $dlqTopic,
    maxRetries: 3,
    baseDelayMs: 200,
);

if (function_exists('pcntl_async_signals') && function_exists('pcntl_signal')) {
    pcntl_async_signals(true);
    pcntl_signal(SIGINT, static fn () => $consumer->stop());
    pcntl_signal(SIGTERM, static fn () => $consumer->stop());
}

$consumer->run();