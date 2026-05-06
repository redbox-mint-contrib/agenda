import { randomUUID } from 'crypto';
import type { MessageAttributeValue } from '@aws-sdk/client-sqs';
import type { Job } from '../Job';
import type { ISqsOptions } from '../types/AgendaConfig';

export interface SqsAgendaEnvelope<DATA = unknown> {
	version: 1;
	backend: 'sqs';
	id: string;
	name: string;
	data?: DATA;
	queuedAt: string;
	scheduledAt: string;
	attempt: number;
	fork?: boolean;
}

export interface EncodedSqsMessage {
	messageBody: string;
	messageAttributes: Record<string, MessageAttributeValue>;
	delaySeconds: number;
	messageGroupId?: string;
	messageDeduplicationId?: string;
	envelope: SqsAgendaEnvelope;
}

export class SqsMessageCodec {
	constructor(private readonly options: ISqsOptions) {}

	encodeJob<DATA>(job: Job<DATA>): EncodedSqsMessage {
		const queuedAt = new Date();
		const scheduledAt = job.attrs.nextRunAt ?? queuedAt;
		const envelope: SqsAgendaEnvelope<DATA> = {
			version: 1,
			backend: 'sqs',
			id: randomUUID(),
			name: job.attrs.name,
			data: job.attrs.data,
			queuedAt: queuedAt.toISOString(),
			scheduledAt: scheduledAt.toISOString(),
			attempt: 0,
			fork: job.attrs.fork
		};

		const messageAttributes: Record<string, MessageAttributeValue> = {
			[`${this.getAttributePrefix()}name`]: {
				DataType: 'String',
				StringValue: job.attrs.name
			},
			[`${this.getAttributePrefix()}scheduledAt`]: {
				DataType: 'String',
				StringValue: envelope.scheduledAt
			}
		};

		if (typeof job.attrs.priority === 'number') {
			messageAttributes[`${this.getAttributePrefix()}priority`] = {
				DataType: 'Number',
				StringValue: String(job.attrs.priority)
			};
		}

		const encoded: EncodedSqsMessage = {
			messageBody: JSON.stringify(envelope),
			messageAttributes,
			delaySeconds: this.calculateDelaySeconds(scheduledAt, queuedAt),
			envelope
		};

		if (this.isFifoQueue()) {
			encoded.messageGroupId = this.getMessageGroupId(job);
			encoded.messageDeduplicationId = envelope.id;
		}

		return encoded;
	}

	decodeMessageBody<DATA>(body: string): SqsAgendaEnvelope<DATA> {
		return JSON.parse(body) as SqsAgendaEnvelope<DATA>;
	}

	private getAttributePrefix() {
		return this.options.messageAttributePrefix ?? 'agenda_';
	}

	private isFifoQueue() {
		return this.options.queueType === 'fifo';
	}

	private getMessageGroupId(job: Job<unknown>) {
		if (this.options.fifoMessageGroupIdStrategy === 'fixed') {
			return this.options.fifoMessageGroupId ?? 'agenda';
		}

		return job.attrs.name;
	}

	private calculateDelaySeconds(scheduledAt: Date, queuedAt: Date) {
		const rawDelay = Math.ceil((scheduledAt.getTime() - queuedAt.getTime()) / 1000);
		return Math.max(0, rawDelay);
	}
}
