import { DeleteMessageCommand, ReceiveMessageCommand, SQSClient } from '@aws-sdk/client-sqs';
import logger from '../Logger';
import { getMaxConcurrency, getMaxRequestsPerCrawl } from '../config';
import { isBlacklistedUrl } from '../utils/crawler_utils';
import DatabaseUpsertQueue from '../db/DBUpsertQueue';
import { getDomainFromUrl } from '../utils/url_utils';

export type Message = {
    url: string;
    receiptHandle: string;
};

export type QueueMessageResult = { type: 'messages'; messages: Message[] } | { type: 'empty' } | { type: 'limit' };

export class Queue {
    private static readonly DOMAIN_ERROR_CACHE_TTL_MS = 5 * 60 * 1000;
    private static receiptHandles: Map<string, string> = new Map();
    private static acceptedRequests = 0;
    private static client: SQSClient;
    private static sqsUrl: string = '';
    private static domainErrorDomains:
        | { promise: Promise<Set<string>>; expiresAt: number | undefined }
        | undefined;

    public static init() {
        const sqsUrl = process.env.SQS_QUEUE_URL;
        if (!sqsUrl) {
            throw new Error('SQS_QUEUE_URL environment variable is not set');
        }

        this.sqsUrl = sqsUrl;
        this.client = new SQSClient({ region: process.env.AWS_DEFAULT_REGION ?? 'eu-west-1' });
        this.domainErrorDomains = undefined;
        this.receiptHandles.clear();
        this.acceptedRequests = 0;
    }

    private static async isDomainErrorRateBlocked(url: string): Promise<boolean> {
        if (
            !this.domainErrorDomains ||
            (this.domainErrorDomains.expiresAt !== undefined && Date.now() >= this.domainErrorDomains.expiresAt)
        ) {
            const cache = {
                promise: Promise.resolve(new Set<string>()),
                expiresAt: undefined as number | undefined,
            };
            cache.promise = DatabaseUpsertQueue.getCrawlerDomainErrorDomains()
                .then((domains) => {
                    const normalizedDomains = new Set(
                        domains.map((domain) => domain.toLowerCase().replace(/^www\./, '')),
                    );
                    if (this.domainErrorDomains === cache) {
                        cache.expiresAt = Date.now() + this.DOMAIN_ERROR_CACHE_TTL_MS;
                    }
                    return normalizedDomains;
                })
                .catch((error) => {
                    if (this.domainErrorDomains === cache) {
                        this.domainErrorDomains = undefined;
                    }
                    throw error;
                });
            this.domainErrorDomains = cache;
        }

        const domains = await this.domainErrorDomains.promise;
        return domains.has(getDomainFromUrl(url));
    }

    public static async getMessages(): Promise<Message[]> {
        logger.debug('Getting messages from SQS queue');

        const desired = Math.ceil(getMaxRequestsPerCrawl() / 10);
        const maxNumberOfMessages = Math.min(10, Math.max(1, desired));
        const messages = await this.client.send(
            new ReceiveMessageCommand({
                QueueUrl: this.sqsUrl,
                MaxNumberOfMessages: maxNumberOfMessages,
                WaitTimeSeconds: 20,
            }),
        );
        if (!messages.Messages || messages.Messages.length === 0) {
            return [];
        }

        const result: Message[] = [];
        for (const message of messages.Messages) {
            if (message.Body && message.ReceiptHandle) {
                Queue.receiptHandles.set(message.Body, message.ReceiptHandle);

                const url = message.Body;
                if (await this.isDomainErrorRateBlocked(url)) {
                    logger.debug(`Domain for URL ${url} is in crawler domain error rates, skipping.`);
                    await this.deleteMessage(url);
                    continue;
                }

                if (isBlacklistedUrl(url)) {
                    await DatabaseUpsertQueue.deleteFromDatabase(url);
                    await this.deleteMessage(url);
                    continue;
                }

                if (await DatabaseUpsertQueue.wasCrawledInLast(url, 60)) {
                    logger.debug(`URL ${url} was crawled in the last 60 hours, skipping.`);
                    await this.deleteMessage(url);
                    continue;
                }

                result.push({
                    url: message.Body,
                    receiptHandle: message.ReceiptHandle,
                });
            }
        }

        logger.debug(`Received ${result.length} messages from SQS`);
        return result;
    }

    public static async getMessage(): Promise<QueueMessageResult> {
        const remainingCapacity = getMaxRequestsPerCrawl() - this.acceptedRequests;
        if (remainingCapacity <= 0) {
            return { type: 'limit' };
        }

        logger.debug('Getting messages from SQS queue');
        const targetCount = Math.min(getMaxConcurrency(), remainingCapacity);
        const result: Message[] = [];
        let waitTimeSeconds = 20;

        while (result.length < targetCount) {
            const capacityLeft = getMaxRequestsPerCrawl() - this.acceptedRequests;
            if (capacityLeft <= 0) {
                break;
            }

            const messages = await this.client.send(
                new ReceiveMessageCommand({
                    QueueUrl: this.sqsUrl,
                    MaxNumberOfMessages: Math.min(10, targetCount - result.length, capacityLeft),
                    WaitTimeSeconds: waitTimeSeconds,
                }),
            );

            if (!messages.Messages || messages.Messages.length === 0) {
                break;
            }

            for (const message of messages.Messages) {
                if (message.Body && message.ReceiptHandle) {
                    Queue.receiptHandles.set(message.Body, message.ReceiptHandle);

                    const url = message.Body;
                    if (await this.isDomainErrorRateBlocked(url)) {
                        logger.debug(`Domain for URL ${url} is in crawler domain error rates, skipping.`);
                        await this.deleteMessage(url);
                        continue;
                    }

                    if (isBlacklistedUrl(url)) {
                        await DatabaseUpsertQueue.deleteFromDatabase(url);
                        await this.deleteMessage(url);
                        continue;
                    }

                    if (await DatabaseUpsertQueue.wasCrawledInLast(url, 60)) {
                        logger.debug(`URL ${url} was crawled in the last 60 hours, skipping.`);
                        await this.deleteMessage(url);
                        continue;
                    }

                    result.push({
                        url: message.Body,
                        receiptHandle: message.ReceiptHandle,
                    });
                    this.acceptedRequests += 1;
                }
            }

            if (result.length > 0) {
                waitTimeSeconds = 0;
            }
        }

        logger.debug(`Received ${result.length} messages from SQS`);

        if (result.length === 0) {
            return { type: 'empty' };
        }

        return { type: 'messages', messages: result };
    }

    public static async deleteMessage(url: string): Promise<void> {
        logger.debug(`Deleting ${url} from SQS queue`);

        const receiptHandle = this.receiptHandles.get(url);
        if (!receiptHandle) {
            logger.warn(`Receipt Handle for ${url} not found.`);
            return;
        }
        logger.debug(`Sending SQS delete request for ${url}`);
        await this.client.send(
            new DeleteMessageCommand({
                QueueUrl: this.sqsUrl,
                ReceiptHandle: receiptHandle,
            }),
        );
        this.receiptHandles.delete(url);
        logger.debug(`Deleted SQS message for ${url}`);
    }
}
