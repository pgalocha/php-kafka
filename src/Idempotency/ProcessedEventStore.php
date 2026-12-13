<?php

declare(strict_types=1);

namespace App\Idempotency;

final class ProcessedEventStore
{
    private string $storageDir;

    public function __construct(?string $storageDir = null)
    {
        $this->storageDir = $storageDir ?? sys_get_temp_dir() . '/php-kafka-processed';
        if (!is_dir($this->storageDir)) {
            mkdir($this->storageDir, 0775, true);
        }
    }

    public function hasProcessed(string $eventId): bool
    {
        return file_exists($this->pathFor($eventId));
    }

    public function markAsProcessed(string $eventId): void
    {
        file_put_contents($this->pathFor($eventId), (string) time(), LOCK_EX);
    }

    private function pathFor(string $eventId): string
    {
        return $this->storageDir . '/' . sha1($eventId) . '.done';
    }
}