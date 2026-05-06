import type { ForkOptions } from 'child_process';
import type { IDatabaseOptions, IDbConfig, IMongoOptions } from './DbOptions';

export type AgendaBackend = 'mongodb' | 'sqs';

export interface ISqsOptions {
	queueUrl: string;
	region: string;
	endpoint?: string;
	waitTimeSeconds?: number;
	visibilityTimeout?: number;
	messageAttributePrefix?: string;
	queueType?: 'standard' | 'fifo';
	fifoMessageGroupIdStrategy?: 'jobName' | 'fixed';
	fifoMessageGroupId?: string;
	maxMessagesPerPoll?: number;
}

export interface IAgendaBaseConfig {
	name?: string;
	defaultConcurrency?: number;
	processEvery?: string | number;
	maxConcurrency?: number;
	defaultLockLimit?: number;
	lockLimit?: number;
	defaultLockLifetime?: number;
	forkHelper?: { path: string; options?: ForkOptions };
	forkedWorker?: boolean;
}

export type IMongoAgendaConstructorConfig = IAgendaBaseConfig &
	(IDatabaseOptions | IMongoOptions | {}) &
	IDbConfig & {
		backend?: 'mongodb';
	};

export type ISqsAgendaConstructorConfig = IAgendaBaseConfig & {
	backend: 'sqs';
	sqs: ISqsOptions;
	};

export type IAgendaConstructorConfig = IMongoAgendaConstructorConfig | ISqsAgendaConstructorConfig;

export interface IAgendaConfig {
	name?: string;

	backend: AgendaBackend;

	defaultConcurrency: number;

	processEvery: number;

	maxConcurrency: number;

	defaultLockLimit: number;

	lockLimit: number;

	defaultLockLifetime: number;
}
