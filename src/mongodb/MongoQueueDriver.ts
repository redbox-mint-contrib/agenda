import { JobDbRepository } from '../JobDbRepository';

export class MongoQueueDriver extends JobDbRepository {
	readonly backend = 'mongodb' as const;
}
