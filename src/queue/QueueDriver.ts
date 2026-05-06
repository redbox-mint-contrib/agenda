import type { Filter, ObjectId, Sort } from 'mongodb';
import type { Job, JobWithId } from '../Job';
import type { AgendaBackend } from '../types/AgendaConfig';
import type { IJobParameters } from '../types/JobParameters';

export interface QueueDriver {
	readonly backend: AgendaBackend;

	connect(): Promise<void>;

	start(): Promise<void>;

	stop(): Promise<void>;

	getJobById(id: string): Promise<IJobParameters | null | undefined>;

	getJobs(
		query: Filter<IJobParameters>,
		sort?: Sort,
		limit?: number,
		skip?: number
	): Promise<IJobParameters[]>;

	removeJobs(query: Filter<IJobParameters>): Promise<number>;

	getQueueSize(): Promise<number>;

	unlockJob(job: Job): Promise<void>;

	unlockJobs(jobIds: ObjectId[]): Promise<void>;

	lockJob(job: JobWithId): Promise<IJobParameters | undefined>;

	getNextJobToRun(
		jobName: string,
		nextScanAt: Date,
		lockDeadline: Date,
		now?: Date
	): Promise<IJobParameters | undefined>;

	saveJobState(job: Job): Promise<void>;

	touch(job: Job): Promise<void>;

	saveJob<DATA = unknown | void>(job: Job<DATA>): Promise<Job<DATA>>;
}
