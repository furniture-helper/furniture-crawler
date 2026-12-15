import { Configuration, log, Log, PlaywrightCrawler, PlaywrightCrawlingContext } from 'crawlee';
import { firefox } from 'playwright';
import { launchOptions as createCamoufoxLaunchOptions } from 'camoufox-js';
import {
    getMaxConcurrency,
    getMaxRequestsPerCrawl,
    getMaxRequestsPerMinute,
    getNavigationTimeoutSecs,
    getPageStorageConstructor,
    getRequestHandlerTimeoutSecs,
} from './config';
import { existsSync, readdirSync, statSync } from 'node:fs';
import path from 'node:path';
import { getSpecialization } from './Specializations/Specialization';
import logger from './Logger';
import DatabaseUpsertQueue from './db/DBUpsertQueue';
import {
    addNewUrls,
    checkForBlackListedUrl,
    checkForRedirect,
    isUselessPage,
    removeCommonElements,
    resolveToAbsoluteUrls,
    waitForDomContentLoaded,
} from './utils/crawler_utils';
import { Queue } from './CrawlerQueue/Queue';
import { getDomainFromUrl } from './utils/url_utils';
import { AbortedRequestError } from './errors';
import { extract_details_from_jsonld_schema } from './utils/json_ld_extraction_utils';
import EventsManager, { CrawlerEventStatus } from './EventsManager/EventsManager';
import KafkaEventsManager from './EventsManager/KafkaEventsManager';

const MAX_CONSECUTIVE_REQUEST_ERRORS = 5;

Configuration.set('systemInfoV2', true);
Configuration.set('availableMemoryRatio', 0.8);
Configuration.set('maxUsedCpuRatio', 0.8);
Configuration.set('containerized', true);

export default class Crawler {
    private crawler!: PlaywrightCrawler;
    private readonly settings = {
        headless: true,
        maxRequestsPerCrawl: getMaxRequestsPerCrawl(),
        maxConcurrency: getMaxConcurrency(),
        maxRequestsPerMinute: getMaxRequestsPerMinute(),
        autoscaledPoolOptions: {
            desiredConcurrencyRatio: 0.8,
            maxConcurrency: getMaxConcurrency(),
        },
        requestHandlerTimeoutSecs: getRequestHandlerTimeoutSecs(),
        persistCookiesPerSession: true,
        navigationTimeoutSecs: getNavigationTimeoutSecs(),
        maxRequestRetries: 0,
    };

    private readonly pageStorageConstructor = getPageStorageConstructor();
    private readonly backoffDomains: Map<string, Date> = new Map();
    private consecutiveRequestErrors = 0;
    private errorStopReason: string | undefined;

    private readonly crawlerLog = new Log({
        level: log.LEVELS.INFO,
    });

    private readonly eventsManager: EventsManager = new KafkaEventsManager();

    private constructor() {
        const originalError = this.crawlerLog.error.bind(this.crawlerLog);

        this.crawlerLog.error = (message?: unknown, ...optionalParams: unknown[]) => {
            const text = [message, ...optionalParams]
                .map((v) => (typeof v === 'string' ? v : v instanceof Error ? v.message : JSON.stringify(v)))
                .join(' ');

            if (
                text.includes('AbortedRequestError') ||
                text.includes('Aborted request for ') ||
                text.includes('received 403 status code') ||
                text.includes('received 429 status code')
            ) {
                return;
            }

            originalError(message as any);
        };
    }

    public static async create(): Promise<Crawler> {
        const instance = new Crawler();

        const installDir = process.env.CAMOUFOX_INSTALL_DIR || '/app/.cache/camoufox';
        const executablePath = Crawler.findCamoufoxExecutable(installDir);

        const camoufoxLaunchOptions = await createCamoufoxLaunchOptions({
            headless: instance.settings.headless,
            humanize: true,
            os: ['windows', 'macos', 'linux'],
            ...(executablePath ? { executable_path: executablePath } : {}),
        });

        instance.crawler = new PlaywrightCrawler({
            ...instance.settings,
            log: instance.crawlerLog,
            preNavigationHooks: [
                checkForBlackListedUrl.bind(instance),
                instance.isInIgnoredDomain.bind(instance),
                async ({ page, request }, gotoOptions) => {
                    gotoOptions.timeout = getNavigationTimeoutSecs() * 1000;
                    gotoOptions.waitUntil = 'domcontentloaded';

                    page.on('response', (response) => {
                        if (response.status() !== 404) {
                            return;
                        }

                        const requestUrl = request.url.replace(/\/+$/, '') || '/';
                        const responseUrl = response.url().replace(/\/+$/, '') || '/';

                        if (
                            responseUrl === requestUrl ||
                            responseUrl.startsWith(requestUrl) ||
                            requestUrl.startsWith(responseUrl)
                        ) {
                            request.userData = {
                                ...(request.userData || {}),
                                statusCode: 404,
                            };
                        }
                    });
                },
                async ({ page }) => {
                    await page.route('**/*', (route) => {
                        const requestType = route.request().resourceType();

                        // Block heavy or unnecessary resources to save ECS memory/bandwidth
                        const blockedTypes = ['image', 'stylesheet', 'media', 'font', 'other'];

                        if (blockedTypes.includes(requestType)) {
                            route.abort();
                        } else {
                            route.continue();
                        }
                    });
                },
                waitForDomContentLoaded.bind(instance),
                // blockAds.bind(instance),
                // blockIframes.bind(instance),
                // blockUnnecessaryResources.bind(instance),
            ],
            postNavigationHooks: [checkForRedirect.bind(instance)],
            requestHandler: instance.requestHandler.bind(instance),
            failedRequestHandler: instance.failedRequestHandler.bind(instance),
            errorHandler: instance.errorHandler.bind(instance),
            browserPoolOptions: {
                useFingerprints: false,
            },
            launchContext: {
                launcher: firefox,
                launchOptions: camoufoxLaunchOptions,
            },
            navigationTimeoutSecs: getNavigationTimeoutSecs(),
            requestHandlerTimeoutSecs: getRequestHandlerTimeoutSecs(),
        });

        return instance;
    }

    private static findCamoufoxExecutable(dir: string): string | null {
        if (!existsSync(dir)) return null;

        const candidates = ['camoufox-bin', 'camoufox', 'firefox', 'firefox-bin', 'camoufox.exe'];
        const stack = [dir];

        while (stack.length > 0) {
            const current = stack.pop();
            if (!current) continue;

            for (const entry of readdirSync(current)) {
                const fullPath = path.join(current, entry);
                const stats = statSync(fullPath);

                if (stats.isDirectory()) {
                    stack.push(fullPath);
                    continue;
                }

                if (candidates.includes(entry)) {
                    return fullPath;
                }
            }
        }

        return null;
    }

    public async run() {
        this.consecutiveRequestErrors = 0;
        this.errorStopReason = undefined;
        await this.crawler.run();
        if (this.errorStopReason) {
            throw new Error(this.errorStopReason);
        }
    }

    public async add(url: string) {
        await this.crawler.addRequests([url]);
    }

    public stop(reason: string) {
        this.crawler.stop(reason);
    }

    public getErrorStopReason(): string | undefined {
        return this.errorStopReason;
    }

    private async requestHandler({ request, page }: PlaywrightCrawlingContext): Promise<void> {
        const startTime = Date.now();
        request.userData.startTime = startTime;

        if (request.userData?.isDownload) {
            await this.removeFromQueueAndSetInactive(request.url);
            await this.addToQueue();
            await this.eventsManager
                .pushCrawlEvent(request.url, Date.now() - startTime, CrawlerEventStatus.FAILURE, 'Download request')
                .catch((err) => {
                    logger.error(err, `Error pushing event for download request: ${request.url}`);
                });
            return;
        }

        if (request.skipNavigation) {
            await this.addToQueue();
            await this.eventsManager
                .pushCrawlEvent(request.url, Date.now() - startTime, CrawlerEventStatus.FAILURE, 'Skip navigation')
                .catch((err) => {
                    logger.error(err, `Error pushing event for skip navigation: ${request.url}`);
                });
            return;
        }

        if (!request.loadedUrl) {
            logger.error(`No loaded URL for request: ${request.url}`);
            await this.removeFromQueueAndSetInactive(request.url);
            await this.addToQueue();
            await this.eventsManager
                .pushCrawlEvent(request.url, Date.now() - startTime, CrawlerEventStatus.FAILURE, 'No loaded URL')
                .catch((err) => {
                    logger.error(err, `Error pushing event for page: ${request.url}`);
                });
            return;
        }

        if (Number(request.userData?.statusCode) === 404) {
            logger.info(`Page ${request.loadedUrl} returned HTTP 404; marking it inactive.`);
            await this.removeFromQueueAndSetInactive(request.url);
            await this.addToQueue();
            await this.eventsManager
                .pushCrawlEvent(request.loadedUrl, Date.now() - startTime, CrawlerEventStatus.FAILURE, 'HTTP 404')
                .catch((err) => {
                    logger.error(err, `Error pushing event for page: ${request.loadedUrl}`);
                });
            return;
        }

        if (Number(request.userData?.statusCode) === 404) {
            logger.info(`Page ${request.loadedUrl} returned HTTP 404; marking it inactive.`);
            await this.removeFromQueueAndSetInactive(request.url);
            await this.addToQueue();
            return;
        }

        logger.debug(`Parsing page: ${request.loadedUrl}`);

        // Abort loading of unnecessary resources to speed up page load
        await page.route('**/*.{png,jpg,jpeg,gif,css,woff}', (route) => route.abort());

        // await page.waitForLoadState('load');
        await page.waitForLoadState('load', { timeout: 5000 }).catch(() => {
            logger.debug(`Load timeout for ${request.loadedUrl}`);
        });

        // wait for network to be idle (or timeout after 5 seconds)
        await page.waitForLoadState('networkidle', { timeout: 5000 }).catch(() => {
            logger.debug(`Network idle timeout for ${request.loadedUrl}`);
        });

        logger.debug(`Page loaded: ${request.loadedUrl} in ${Date.now() - startTime} ms`);

        // Check if the page is considered "useless" and should not be crawled
        if (await isUselessPage(request.loadedUrl, page)) {
            logger.debug(`Skipping useless page: ${request.loadedUrl}`);
            await this.removeFromQueueAndSetInactive(request.url);
            await this.addToQueue();
            await this.eventsManager
                .pushCrawlEvent(request.loadedUrl, Date.now() - startTime, CrawlerEventStatus.FAILURE, 'Useless page')
                .catch((err) => {
                    logger.error(err, `Error pushing event for useless page: ${request.loadedUrl}`);
                });
            return;
        }

        // A specialization is a set of custom actions that will be applied to a page from a specific website.
        // For example, hiding pop-ups, closing modals, or any other action that improves data extraction.
        const specialization = await getSpecialization(request.loadedUrl, page);
        if (specialization) {
            logger.debug(`Resolving specialization for ${request.loadedUrl}`);
            await specialization.apply();
        }

        await resolveToAbsoluteUrls(page);
        logger.debug(`Resolved relative URLs to absolute for page: ${request.loadedUrl}`);

        await removeCommonElements(page);

        // Store the page using the selected storage mechanism
        logger.debug(`Working on storing page: ${request.loadedUrl}`);
        const storage = new this.pageStorageConstructor(request.loadedUrl, page);
        await storage.store();

        await Queue.deleteMessage(request.url);
        logger.debug(`Completed processing for page: ${request.loadedUrl}`);

        await addNewUrls(request.loadedUrl, page).catch((err) => {
            logger.error(err, `Error adding new URLs from page: ${request.loadedUrl}`);
        });

        await extract_details_from_jsonld_schema(request.loadedUrl, page, this.eventsManager).catch((err) => {
            logger.error(err, `Error extracting JSON-LD details from page: ${request.loadedUrl}`);
        });

        const duration = Date.now() - startTime;
        await this.eventsManager
            .pushCrawlEvent(request.loadedUrl, duration, CrawlerEventStatus.SUCCESS)
            .catch((err) => {
                logger.error(err, `Error pushing event for page: ${request.loadedUrl}`);
            });

        if (!this.errorStopReason) {
            this.consecutiveRequestErrors = 0;
        }
        await this.addToQueue();
    }

    private async failedRequestHandler({ request }: PlaywrightCrawlingContext, error: unknown): Promise<void> {
        if (error instanceof AbortedRequestError) {
            return;
        }

        if (!request.skipNavigation && !this.errorStopReason) {
            this.consecutiveRequestErrors++;
            if (this.consecutiveRequestErrors >= MAX_CONSECUTIVE_REQUEST_ERRORS) {
                this.errorStopReason = `Crawler stopped after ${MAX_CONSECUTIVE_REQUEST_ERRORS} consecutive request errors`;
                this.stop(this.errorStopReason);
            }
        }

        await this.addToQueue();
        logger.error(error, `Request failed for ${request.url}`);

        if (
            error instanceof Error &&
            (error.message.includes('received 429 status code') || error.message.includes('received 403 status code'))
        ) {
            const domain = getDomainFromUrl(request.url);
            this.backoffDomains.set(domain, new Date());
        }

        let duration = -1;
        if (request.userData.startTime) {
            duration = Date.now() - request.userData.startTime;
        }
        await this.eventsManager
            .pushCrawlEvent(
                request.url,
                duration,
                CrawlerEventStatus.FAILURE,
                error instanceof Error ? error.message : String(error),
            )
            .catch((err) => {
                logger.error(err, `Error pushing failure event for page: ${request.loadedUrl}`);
            });
    }

    private async errorHandler({ request }: PlaywrightCrawlingContext, error: unknown): Promise<void> {
        if (error instanceof AbortedRequestError) {
            return;
        }

        await this.addToQueue();

        if (
            error instanceof Error &&
            (error.message.includes('received 429 status code') || error.message.includes('received 403 status code'))
        ) {
            request.noRetry = true;
            const domain = getDomainFromUrl(request.url);
            this.backoffDomains.set(domain, new Date());
        }
    }

    private async addToQueue(): Promise<void> {
        if (this.errorStopReason) return;

        const pending = this.crawler.requestQueue?.getPendingCount() || 999999;
        logger.debug(`Crawler request list size: ${pending}`);
        if (pending >= 5) return;

        try {
            const messages = await Queue.getMessage();
            for (const message of messages) {
                if (this.errorStopReason) break;
                await this.add(message.url);
            }
        } catch (err) {
            if (err instanceof Error && err.message === 'No messages received from SQS') {
                logger.info('No messages in the queue to add.');
            } else {
                logger.error(err, 'Error adding new URL from queue');
            }
        }
    }

    private async removeFromQueueAndSetInactive(url: string): Promise<void> {
        await DatabaseUpsertQueue.setInactive(url);
        await Queue.deleteMessage(url);
    }

    private isInIgnoredDomain({ request }: PlaywrightCrawlingContext) {
        const domain = getDomainFromUrl(request.url);
        if (this.backoffDomains.has(domain)) {
            const backOffStart = this.backoffDomains.get(domain)!;
            const backOffDuration = 60 * 1000; // 1 minute backoff
            const timeSinceBackoff = Date.now() - backOffStart.getTime();
            if (timeSinceBackoff < backOffDuration) {
                logger.info(
                    `Backing off from domain ${domain} for ${Math.ceil((backOffDuration - timeSinceBackoff) / 1000)} seconds`,
                );
                request.noRetry = true;
                request.skipNavigation = true;
                throw new AbortedRequestError(request.url);
            } else {
                this.backoffDomains.delete(domain);
            }
        }
    }
}
