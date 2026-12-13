<?php

declare(strict_types= 1);

namespace App\Event;

use DateTimeImmutable;
use JsonException;
use Ramsey\Uuid\Uuid;

final readonly class OrderCreatedEvent
{
    public function __construct(
        public string $eventId,
        public string $orderId,
        public string $customerId,
        public int $amountInCents,
        public string $occurredAt,
    ) {}

    public static function create(string $orderId, string $customerId, int $amountInCents): self
    {
        return new self(
            eventId: Uuid::uuid4()->toString(),
            orderId: $orderId,
            customerId: $customerId,
            amountInCents: $amountInCents,
            occurredAt: (new DateTimeImmutable())->format(DateTimeImmutable::ATOM),
        );
    }

    /** @throws JsonException */
    public function toJson(): string
    {
        return json_encode([
            'event_id' => $this->eventId,
            'event_type' => 'order.created',
            'order_id' => $this->orderId,
            'customer_id' => $this->customerId,
            'amount_in_cents' => $this->amountInCents,
            'occurred_at' => $this->occurredAt,
        ], JSON_THROW_ON_ERROR);
    }

    /** @throws JsonException */
    public static function fromJson(string $payload): self
    {
        /** @var array<string, mixed> $data */
        $data = json_decode($payload, true, 512, JSON_THROW_ON_ERROR);

        return new self(
            eventId: (string) ($data['event_id'] ?? ''),
            orderId: (string) ($data['order_id'] ?? ''),
            customerId: (string) ($data['customer_id'] ?? ''),
            amountInCents: (int) ($data['amount_in_cents'] ?? 0),
            occurredAt: (string) ($data['occurred_at'] ?? ''),
        );
    }
}
