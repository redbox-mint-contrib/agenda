import {
	SQSClient,
	SendMessageCommand,
	type SQSClientConfig
} from '@aws-sdk/client-sqs';
import type { Filter, ObjectId, Sort } from 'mongodb';
import type { Agenda } from '../index';
import type { Job, JobWithId } from '../Job';
import { UnsupportedFeatureError } from '../errors/UnsupportedFeatureError';
import type { QueueDriver } from '../queue/QueueDriver';
import type { ISqsOptions } from '../types/AgendaConfig';
import type { IJobParameters } from '../types/JobParameters';
import { SqsConsumer } from './SqsConsumer';
import { SqsMessageCodec } from './SqsMessageCodec';

export class SqsQueueDriver implements QueueDriver {
	readonly backend = 'sqs' as const;

	private readonly client: SQSClient;

	private readonly codec: SqsMessageCodec;

	private readonly consumer: SqsConsumer;

	constructor(
		private readonly agenda: Agenda,
		private readonly options: ISqsOptions,
		client?: SQSClient
	) {
		this.client = client ?? new SQSClient(this.getClientConfig(options));
		this.codec = new SqsMessageCodec(options);
		this.consumer = new SqsConsumer(
			agenda,
			this.client,
			options.queueUrl,
			this.codec,
			options.maxMessagesPerPoll ?? 10,
			options.waitTimeSeconds ?? 20,
			options.visibilityTimeout
		);
	}

	async connect(): Promise<void> {
		this.agenda.emit('ready');
	}

	async start(): Promise<void> {
		this.consumer.start();
	}

	async stop(): Promise<void> {
		await this.consumer.stop();
	}

	async getJobById(): Promise<IJobParameters | undefined> {
		throw new UnsupportedFeatureError('SQS backend does not support persisted job lookup');
	}

	async getJobs(
		_query: Filter<IJobParameters>,
		_sort?: Sort,
		_limit?: number,
		_skip?: number
	): Promise<IJobParameters[]> {
		throw new UnsupportedFeatureError('SQS backend does not support jobs()');
	}

	async removeJobs(_query: Filter<IJobParameters>): Promise<number> {
		throw new UnsupportedFeatureError('SQS backend does not support cancel()');
	}

	async getQueueSize(): Promise<number> {
		throw new UnsupportedFeatureError('SQS backend does not support queue size inspection');
	}

	async unlockJob(_job: Job): Promise<void> {
		throw new UnsupportedFeatureError('SQS backend does not support unlockJob()');
	}

	async unlockJobs(_jobIds: ObjectId[]): Promise<void> {
		throw new UnsupportedFeatureError('SQS backend does not support unlockJobs()');
	}

	async lockJob(_job: JobWithId): Promise<IJobParameters | undefined> {
		throw new UnsupportedFeatureError('SQS backend does not support Mongo-style locking');
	}

	async getNextJobToRun(
		_jobName: string,
		_nextScanAt: Date,
		_lockDeadline: Date,
		_now?: Date
	): Promise<IJobParameters | undefined> {
		throw new UnsupportedFeatureError('SQS backend does not support Mongo-style polling');
	}

	async saveJobState(job: Job): Promise<void> {
		if (job.attrs.sqs?.receiptHandle) {
			return;
		}

		throw new UnsupportedFeatureError('SQS backend does not persist job state');
	}

	async touch(job: Job): Promise<void> {
		await this.consumer.touch(job);
	}

	async saveJob<DATA = unknown | void>(job: Job<DATA>): Promise<Job<DATA>> {
		this.validateJob(job);
		const encoded = this.codec.encodeJob(job);
		const response = await this.client.send(
			new SendMessageCommand({
				QueueUrl: this.options.queueUrl,
				MessageBody: encoded.messageBody,
				MessageAttributes: encoded.messageAttributes,
				DelaySeconds: encoded.delaySeconds,
				MessageGroupId: encoded.messageGroupId,
				MessageDeduplicationId: encoded.messageDeduplicationId
			})
		);

		job.attrs.nextRunAt = new Date(encoded.envelope.scheduledAt);
		job.attrs.lastFinishedAt = undefined;
		job.attrs.sqs = {
			receiptHandle: '',
			messageId: response.MessageId,
			receiveCount: 0
		};

		return job;
	}

	private validateJob(job: Job) {
		if (job.attrs.type === 'single' || job.attrs.repeatInterval || job.attrs.repeatAt) {
			throw new UnsupportedFeatureError(
				'SQS backend does not support recurring jobs. Use an external scheduler to enqueue recurring jobs.'
			);
		}

		if (job.attrs.unique) {
			throw new UnsupportedFeatureError('SQS backend does not support unique()');
		}

		if (job.attrs.disabled) {
			throw new UnsupportedFeatureError('SQS backend does not support disabled queued jobs');
		}

		if (job.attrs.fork) {
			throw new UnsupportedFeatureError('SQS backend does not support forkMode()');
		}

		const definition = this.agenda.definitions[job.attrs.name];
		if (definition && definition.priority !== undefined && definition.priority !== 0) {
			throw new UnsupportedFeatureError('SQS backend only supports the default priority');
		}

		if (typeof job.attrs.priority === 'number' && job.attrs.priority !== 0) {
			throw new UnsupportedFeatureError('SQS backend only supports the default priority');
		}

		if (!job.attrs.nextRunAt) {
			throw new Error(`job ${job.attrs.name} has an invalid nextRunAt`);
		}

		if (Number.isNaN(job.attrs.nextRunAt.getTime())) {
			throw new Error(`job ${job.attrs.name} has an invalid nextRunAt`);
		}

		const delaySeconds = Math.ceil((job.attrs.nextRunAt.getTime() - Date.now()) / 1000);
		if (delaySeconds > 900) {
			throw new UnsupportedFeatureError(
				'SQS backend only supports schedule() delays up to 15 minutes'
			);
		}
	}

	private getClientConfig(options: ISqsOptions): SQSClientConfig {
		return {
			region: options.region,
			endpoint: options.endpoint
		};
	}
}
