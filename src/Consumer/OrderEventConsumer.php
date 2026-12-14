<?php

declare(strict_types=1);

namespace App\Consumer;

use App\Event\OrderCreatedEvent;
use App\Idempotency\ProcessedEventStore;
use RdKafka\Conf;
use RdKafka\KafkaConsumer;
use RdKafka\Message;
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
    ) {
        $conf = new Conf();
        $conf->set('metadata.broker.list', $brokers);
        $conf->set('group.id', $groupId);
        $conf->set('auto.offset.reset', 'earliest');
        // Commit manual após processar com sucesso evita perder mensagens em caso de erro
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
                RD_KAFKA_RESP_ERR_NO_ERROR => $this->handleMessage($message),
                RD_KAFKA_RESP_ERR__PARTITION_EOF,
                RD_KAFKA_RESP_ERR__TIMED_OUT => null,
                default => fwrite(STDERR, "[Consumer] Erro Kafka: {$message->errstr()}\n"),
            };
        }

        $this->consumer->close();
        echo "[Consumer] Encerrado com segurança.\n";
    }

    private function handleMessage(Message $message): void
    {
        try {
            $event = OrderCreatedEvent::fromJson((string) $message->payload);

            if ($this->processedStore->hasProcessed($event->eventId)) {
                echo "[Consumer] Evento duplicado ignorado: {$event->eventId}\n";
                $this->consumer->commitAsync($message);
                return;
            }

            // Lógica de negócio (ex.: reservar stock, enviar email, atualizar projeção)
            echo sprintf(
                "[Consumer] Processada encomenda %s (cliente %s, valor %d cêntimos) [partição %d, offset %d]\n",
                $event->orderId,
                $event->customerId,
                $event->amountInCents,
                $message->partition,
                $message->offset,
            );

            $this->processedStore->markAsProcessed($event->eventId);
            $this->consumer->commitAsync($message);
        } catch (Throwable $e) {
            // Aqui podes enviar para um tópico DLQ e commitar o offset, ou deixar sem commit para reprocessar
            fwrite(STDERR, "[Consumer] Falha ao processar mensagem: {$e->getMessage()}\n");
        }
    }
}