import amqplib, { Channel, ChannelModel } from 'amqplib';
import { DomainEvent } from '../../domain/events/domain-event';
import { EventBusPort } from '../../domain/ports/ports';

/**
 * RabbitMQ AMQP adapter using a durable topic exchange (`flowqueue.events`)
 * paired with a dead-letter exchange (`flowqueue.dlx`) for resilient event broadcasting.
 */
export class RabbitMqEventBusAdapter implements EventBusPort {
  private connection?: ChannelModel;
  private channel?: Channel;
  private readonly exchange = 'flowqueue.events';
  private readonly dlxExchange = 'flowqueue.dlx';

  constructor(private readonly amqpUrl: string) {}

  public async connect(): Promise<void> {
    this.connection = await amqplib.connect(this.amqpUrl);
    this.channel = await this.connection.createChannel();

    await this.channel.assertExchange(this.dlxExchange, 'topic', { durable: true });
    await this.channel.assertExchange(this.exchange, 'topic', { durable: true });

    await this.channel.assertQueue('flowqueue.audit.dlq', { durable: true });
    await this.channel.bindQueue('flowqueue.audit.dlq', this.dlxExchange, '#');

    await this.channel.assertQueue('flowqueue.audit', {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': this.dlxExchange,
      },
    });
    await this.channel.bindQueue('flowqueue.audit', this.exchange, 'job.*');
    await this.channel.bindQueue('flowqueue.audit', this.exchange, 'batch.*');
  }

  public async publish<T>(event: DomainEvent<T>): Promise<void> {
    if (!this.channel) {
      throw new Error('RabbitMqEventBusAdapter is not connected.');
    }

    const buffer = Buffer.from(JSON.stringify(event), 'utf-8');
    this.channel.publish(this.exchange, event.routingKey, buffer, {
      persistent: true,
      contentType: 'application/json',
      messageId: event.eventId,
      correlationId: event.correlationId,
      timestamp: Date.now(),
    });
  }

  public async publishBatch(events: DomainEvent[]): Promise<void> {
    for (const event of events) {
      await this.publish(event);
    }
  }

  public async close(): Promise<void> {
    await this.channel?.close();
    await this.connection?.close();
  }
}
