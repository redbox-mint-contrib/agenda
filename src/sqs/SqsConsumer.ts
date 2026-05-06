import debug = require('debug');
import {
	ChangeMessageVisibilityCommand,
	DeleteMessageCommand,
	Message,
	ReceiveMessageCommand,
	type SQSClient
} from '@aws-sdk/client-sqs';
import type { Agenda } from '../index';
import { Job } from '../Job';
import type { SqsAgendaEnvelope } from './SqsMessageCodec';
import { SqsMessageCodec } from './SqsMessageCodec';

const log = debug('agenda:sqs-consumer');

interface RunningMessageContext {
	receiptHandle: string;
	messageId?: string;
	job: Job;
}

export class SqsConsumer {
	private isRunning = false;

	private pollingPromise?: Promise<void>;

	private inflight = new Map<string, RunningMessageContext>();

	constructor(
		private readonly agenda: Agenda,
		private readonly client: SQSClient,
		private readonly queueUrl: string,
		private readonly codec: SqsMessageCodec,
		private readonly maxMessagesPerPoll: number,
		private readonly waitTimeSeconds: number,
		private readonly visibilityTimeout?: number
	) {}

	start() {
		if (this.isRunning) {
			return;
		}

		this.isRunning = true;
		this.pollingPromise = this.pollLoop();
	}

	async stop() {
		this.isRunning = false;
		await this.pollingPromise;
		this.pollingPromise = undefined;
	}

	async touch(job: Job) {
		const receiptHandle = job.attrs.sqs?.receiptHandle;
		if (!receiptHandle) {
			throw new Error(`job ${job.attrs.name} has no SQS receipt handle`);
		}

		const definition = this.agenda.definitions[job.attrs.name];
		const visibilityTimeout =
			this.visibilityTimeout ??
			(definition ? Math.max(1, Math.ceil(definition.lockLifetime / 1000)) : undefined);

		await this.client.send(
			new ChangeMessageVisibilityCommand({
				QueueUrl: this.queueUrl,
				ReceiptHandle: receiptHandle,
				VisibilityTimeout: visibilityTimeout
			})
		);
	}

	private async pollLoop(): Promise<void> {
		while (this.isRunning) {
			try {
				await this.pollOnce();
			} catch (error) {
				this.agenda.emit('error', error as Error);
			}
		}
	}

	private async pollOnce(): Promise<void> {
		if (this.inflight.size >= this.agenda.attrs.maxConcurrency) {
			await new Promise(resolve => {
				setTimeout(resolve, 25);
			});
			return;
		}

		const availableSlots = Math.max(1, this.agenda.attrs.maxConcurrency - this.inflight.size);
		const response = await this.client.send(
			new ReceiveMessageCommand({
				QueueUrl: this.queueUrl,
				MaxNumberOfMessages: Math.min(this.maxMessagesPerPoll, availableSlots, 10),
				WaitTimeSeconds: this.waitTimeSeconds,
				VisibilityTimeout: this.visibilityTimeout,
				MessageAttributeNames: ['All'],
				AttributeNames: ['All']
			})
		);

		const messages = response.Messages ?? [];
		await Promise.all(messages.map(message => this.handleMessage(message)));
	}

	private async handleMessage(message: Message): Promise<void> {
		if (!message.Body || !message.ReceiptHandle) {
			return;
		}

		const envelope = this.codec.decodeMessageBody(message.Body);
		const definition = this.agenda.definitions[envelope.name];
		if (!definition) {
			log('dropping SQS message for unknown job %s', envelope.name);
			await this.deleteMessage(message.ReceiptHandle);
			return;
		}

		const runningForJob = Array.from(this.inflight.values()).filter(
			context => context.job.attrs.name === envelope.name
		).length;
		if (definition.concurrency && runningForJob >= definition.concurrency) {
			return;
		}

		const job = this.createJobFromMessage(message, envelope);
		const key = message.ReceiptHandle;
		const initialFailCount = job.attrs.failCount ?? 0;
		this.inflight.set(key, { receiptHandle: key, messageId: message.MessageId, job });

		try {
			await job.run();
			if ((job.attrs.failCount ?? 0) > initialFailCount) {
				return;
			}
			await this.deleteMessage(key);
		} finally {
			this.inflight.delete(key);
		}
	}

	private createJobFromMessage(message: Message, envelope: SqsAgendaEnvelope): Job {
		const receiveCount = Number(message.Attributes?.ApproximateReceiveCount ?? '1');
		const priority = this.agenda.definitions[envelope.name]?.priority ?? 0;

		return new Job(
			this.agenda,
			{
				name: envelope.name,
				data: envelope.data,
				type: 'normal',
				priority,
				nextRunAt: new Date(envelope.scheduledAt),
				fork: envelope.fork,
				lockedAt: new Date(),
				sqs: {
					receiptHandle: message.ReceiptHandle!,
					messageId: message.MessageId,
					receiveCount
				}
			},
			true
		);
	}

	private async deleteMessage(receiptHandle: string) {
		await this.client.send(
			new DeleteMessageCommand({
				QueueUrl: this.queueUrl,
				ReceiptHandle: receiptHandle
			})
		);
	}
}
