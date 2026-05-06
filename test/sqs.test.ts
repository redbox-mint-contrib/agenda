import { expect } from 'chai';
import * as sinon from 'sinon';
import {
	ChangeMessageVisibilityCommand,
	DeleteMessageCommand,
	SendMessageCommand,
	type Message,
	type SQSClient
} from '@aws-sdk/client-sqs';
import { Agenda, Job, UnsupportedFeatureError, type ISqsOptions } from '../src';
import { SqsQueueDriver } from '../src/sqs/SqsQueueDriver';
import { SqsConsumer } from '../src/sqs/SqsConsumer';
import { SqsMessageCodec } from '../src/sqs/SqsMessageCodec';

type StubbedSqsClient = {
	send: sinon.SinonStub;
};

const defaultSqsOptions: ISqsOptions = {
	queueUrl: 'https://sqs.ap-southeast-2.amazonaws.com/123456789012/test-queue',
	region: 'ap-southeast-2',
	waitTimeSeconds: 0,
	maxMessagesPerPoll: 10
};

const createAgenda = (options: Partial<ISqsOptions> = {}) => {
	const sqs = { ...defaultSqsOptions, ...options };
	const client: StubbedSqsClient = {
		send: sinon.stub().resolves({})
	};
	const agenda = new Agenda({ backend: 'sqs', sqs });
	const driver = new SqsQueueDriver(agenda, sqs, client as unknown as SQSClient);
	agenda.db = driver;

	return { agenda, client, driver, sqs };
};

const toMessage = (codec: SqsMessageCodec, job: Job, overrides?: Partial<Message>): Message => {
	const encoded = codec.encodeJob(job);

	return {
		Body: encoded.messageBody,
		ReceiptHandle: 'receipt-handle',
		MessageId: 'message-id',
		Attributes: {
			ApproximateReceiveCount: '1'
		},
		...overrides
	};
};

describe('SQS backend', () => {
	afterEach(() => {
		sinon.restore();
	});

	it('sends now() jobs to SQS', async () => {
		const { agenda, client, sqs } = createAgenda();
		client.send.resolves({ MessageId: 'message-123' });

		agenda.define('send email', async () => {});

		const job = await agenda.now('send email', { to: 'user@example.com' });
		const command = client.send.firstCall.args[0] as SendMessageCommand;
		const envelope = JSON.parse(command.input.MessageBody as string);

		expect(client.send.calledOnce).to.equal(true);
		expect(command).to.be.instanceOf(SendMessageCommand);
		expect(command.input.QueueUrl).to.equal(sqs.queueUrl);
		expect(command.input.DelaySeconds).to.equal(0);
		expect(envelope).to.include({
			backend: 'sqs',
			name: 'send email'
		});
		expect(envelope.data).to.deep.equal({ to: 'user@example.com' });
		expect(job.attrs.sqs).to.deep.include({
			messageId: 'message-123',
			receiveCount: 0
		});
	});

	it('rejects recurring jobs on SQS', async () => {
		const { agenda } = createAgenda();
		agenda.define('sync records', async () => {});

		try {
			await agenda.every('5 minutes', 'sync records');
			expect.fail('expected every() to throw');
		} catch (error) {
			expect(error).to.be.instanceOf(UnsupportedFeatureError);
			expect((error as Error).message).to.include('does not support every()');
		}
	});

	it('rejects schedule() delays greater than 15 minutes', async () => {
		const { agenda } = createAgenda();
		agenda.define('sync records', async () => {});

		try {
			await agenda.schedule(new Date(Date.now() + 16 * 60 * 1000), 'sync records');
			expect.fail('expected schedule() to throw');
		} catch (error) {
			expect(error).to.be.instanceOf(UnsupportedFeatureError);
			expect((error as Error).message).to.include('up to 15 minutes');
		}
	});

	it('extends message visibility on touch()', async () => {
		const { agenda, client, sqs } = createAgenda();
		agenda.define('long job', async () => {}, { lockLifetime: 2500 });

		const job = new Job(agenda, {
			name: 'long job',
			type: 'normal',
			lockedAt: new Date(),
			sqs: {
				receiptHandle: 'receipt-1',
				receiveCount: 1
			}
		});

		await job.touch(50);

		const command = client.send.firstCall.args[0] as ChangeMessageVisibilityCommand;
		expect(command).to.be.instanceOf(ChangeMessageVisibilityCommand);
		expect(command.input).to.deep.equal({
			QueueUrl: sqs.queueUrl,
			ReceiptHandle: 'receipt-1',
			VisibilityTimeout: 3
		});
		expect(job.attrs.progress).to.equal(50);
	});

	it('deletes SQS messages after successful execution', async () => {
		const { agenda, client, sqs } = createAgenda();
		agenda.define('success job', async () => {});

		const codec = new SqsMessageCodec(sqs);
		const consumer = new SqsConsumer(
			agenda,
			client as unknown as SQSClient,
			sqs.queueUrl,
			codec,
			10,
			0,
			30
		);
		const job = new Job(agenda, { name: 'success job', type: 'normal', data: { ok: true } });

		await (
			consumer as unknown as {
				handleMessage(message: Message): Promise<void>;
			}
		).handleMessage(toMessage(codec, job));

		const command = client.send.firstCall.args[0] as DeleteMessageCommand;
		expect(client.send.calledOnce).to.equal(true);
		expect(command).to.be.instanceOf(DeleteMessageCommand);
		expect(command.input.QueueUrl).to.equal(sqs.queueUrl);
		expect(command.input.ReceiptHandle).to.equal('receipt-handle');
	});

	it('keeps SQS messages for retry after failed execution', async () => {
		const { agenda, client, sqs } = createAgenda();
		agenda.define('failing job', async () => {
			throw new Error('boom');
		});

		const codec = new SqsMessageCodec(sqs);
		const consumer = new SqsConsumer(
			agenda,
			client as unknown as SQSClient,
			sqs.queueUrl,
			codec,
			10,
			0,
			30
		);
		const job = new Job(agenda, { name: 'failing job', type: 'normal', data: { ok: false } });

		await (
			consumer as unknown as {
				handleMessage(message: Message): Promise<void>;
			}
		).handleMessage(toMessage(codec, job));

		expect(client.send.called).to.equal(false);
	});

	it('adds FIFO metadata when configured for FIFO queues', () => {
		const { agenda, sqs } = createAgenda({
			queueType: 'fifo',
			fifoMessageGroupIdStrategy: 'fixed',
			fifoMessageGroupId: 'agenda-group'
		});
		agenda.define('fifo job', async () => {});

		const codec = new SqsMessageCodec(sqs);
		const job = new Job(agenda, { name: 'fifo job', type: 'normal' });
		const encoded = codec.encodeJob(job);

		expect(encoded.messageGroupId).to.equal('agenda-group');
		expect(encoded.messageDeduplicationId).to.be.a('string');
	});
});
