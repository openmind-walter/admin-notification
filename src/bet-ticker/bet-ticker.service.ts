import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import axios from 'axios'
import Redis from 'ioredis'
import { Client } from 'pg'
import { Observable, Subject } from 'rxjs'

import { BET_TICKER_NOTIFICATION_KEY_NAME } from '../shared/constants/bet-ticker.constant'
import { IApiResponse } from '../shared/interfaces/api-response.interface'
import SSEOnConnectionDto from './dto/sse-on-connection.dto'
import { IBetTickerBet } from './interfaces/bet-ticker-bet.interface'
import { BetTickerDatabaseNotificationStatus, IBetTickerDatabaseNotification } from './interfaces/bet-ticker-database-notification.interface'
import {
	IBetTickerFilterData,
	IBetTickerFilterDataEventName,
	IBetTickerFilterDataLeagueName,
	IBetTickerFilterDataMarketName,
} from './interfaces/bet-ticker-filter-data.interface'
import { IBetsFilters, IMarketFilter } from './interfaces/bet-ticker-filters.interface'
import { BetTickerResponseType, ChangeType, IBetTickerResponseData } from './interfaces/bet-ticker-response-data.interface'
import { ILivePnlReq, ILivePnlRes, ISinglePNL } from './interfaces/live-pnl.interface'

@Injectable()
export class BetTickerService implements OnModuleInit, OnModuleDestroy {
	filterData = new Map<string, IBetsFilters | null>()
	private readonly userStreams = new Map<string, Subject<{ data: IBetTickerResponseData }>>()
	private client: Client
	private logger: Logger
	private keepAliveInterval: NodeJS.Timeout
	private idleCheckInterval: NodeJS.Timeout
	private lastActivityTime = Date.now()
	private redisClient: Redis
	private redisErrorCount = 0

	constructor(private readonly configService: ConfigService) {
		this.logger = new Logger('BetTickerService')

		this.redisClient = new Redis(this.configService.get<string>('REDIS_BE2_URL'), {
			maxRetriesPerRequest: 2,
			lazyConnect: true, // Don't connect immediately
			connectTimeout: 5000, // 5 second connection timeout
		})

		// Handle connection events
		this.redisClient.on('error', (error) => {
			this.redisErrorCount++
			this.logger.error(`Redis connection error ${this.redisErrorCount}/3:`, error.message)

			if (this.redisErrorCount >= 3) {
				this.logger.error('Max Redis connection errors reached. Application will shutdown.')
				process.exit(1)
			}
		})

		this.redisClient.on('end', () => {
			this.logger.error('Redis connection ended. Application will shutdown.')
			process.exit(1) // Quit the app
		})

		this.redisClient.on('connect', () => {
			this.logger.log('Redis connected successfully')
			this.redisErrorCount = 0 // Reset error count on successful connection
		})

		this.redisClient.on('reconnecting', () => {
			this.logger.warn('Redis reconnecting...')
		})
	}

	private touchActivity() {
		this.lastActivityTime = Date.now()
	}

	async onModuleInit() {
		try {
			const keys = await this.redisClient.keys('bet_ticker_*')
			if (keys.length > 0) {
				await this.redisClient.del(keys)
				this.logger.log(`Deleted all keys with pattern bet_ticker_* from Redis`)
			} else {
				this.logger.log(`No keys with pattern bet_ticker_* found in Redis`)
			}

			const betsResponse = await this.getAllBets()
			const bets = betsResponse.data.result
			for (const bet of bets) {
				const key = `bet_ticker_${bet.INTERNAL_BET_ID}`
				await this.redisClient.set(key, JSON.stringify(bet))
			}
			this.logger.log(`Saved ${bets.length} bets individually in Redis`)
			bets.length = 0
			betsResponse.data.result = []

			this.client = new Client({
				connectionString: this.configService.get<string>('DATABASE_URL'),
			})

			await this.client.connect()
			this.keepAliveInterval = setInterval(() => {
				;(async () => {
					try {
						await this.client.query('SELECT 1')
						this.logger.debug('Keep-alive query sent to PostgreSQL')
					} catch (err) {
						this.logger.error('PostgreSQL keep-alive failed:', err)
					}
				})()
			}, 200000)

			this.client.on('notification', (notification) => {
				;(async () => {
					try {
						this.logger.debug(`Notification Payload: ${notification.payload}`)

						if (notification.payload) {
							const payload = JSON.parse(notification.payload) as IBetTickerDatabaseNotification

							await this.lockBet(payload.INTERNAL_BET_ID.toString(), async () => {
								const response = await this.getBetById(payload.INTERNAL_BET_ID.toString())
								let bets = JSON.parse(JSON.stringify(response.data.result))
								if (bets.length == 0) {
									await new Promise((resolve) => setTimeout(resolve, 2000))
									const response = await this.getBetById(payload.INTERNAL_BET_ID.toString())
									bets = JSON.parse(JSON.stringify(response.data.result))
								}
								this.logger.debug(
									`respont recieved from backedend bet get by Id ${payload.INTERNAL_BET_ID.toString()} : ${JSON.stringify(response.data)} `,
								)
								if (
									bets.length == 0 &&
									(payload.STATUS === BetTickerDatabaseNotificationStatus.SETTLED ||
										payload.STATUS === BetTickerDatabaseNotificationStatus.CANCELLED ||
										payload.STATUS === BetTickerDatabaseNotificationStatus.LAPSED ||
										payload.STATUS === BetTickerDatabaseNotificationStatus.VOID)
								) {
									const cachedBet = await this.getBetFromRedis(payload.INTERNAL_BET_ID.toString())

									if (cachedBet) {
										this.logger.debug(`[${payload.STATUS}] Removing bet from Redis (found in Redis): ${cachedBet.INTERNAL_BET_ID}`)
										await this.removeFromRedis(cachedBet.INTERNAL_BET_ID.toString())
										this.removeFromConcernedUser(cachedBet)
									} else {
										this.logger.warn(`[${payload.STATUS}] Bet ${payload.INTERNAL_BET_ID} not found in Redis, nothing to remove.`)
									}
								}

								for (const bet of bets) {
									if (payload.STATUS === BetTickerDatabaseNotificationStatus.PENDING) {
										this.logger.debug(`[PENDING] Adding pending bet to Redis: ${bet.INTERNAL_BET_ID}`)
										await this.addToRedis(bet)
										this.sendToConcernedUser(bet)
									} else if (
										payload.STATUS === BetTickerDatabaseNotificationStatus.SETTLED ||
										payload.STATUS === BetTickerDatabaseNotificationStatus.CANCELLED ||
										payload.STATUS === BetTickerDatabaseNotificationStatus.LAPSED ||
										payload.STATUS === BetTickerDatabaseNotificationStatus.VOID
									) {
										this.logger.debug(`[${payload.STATUS}] Removing bet from Redis: ${bet.INTERNAL_BET_ID}`)
										await this.removeFromRedis(bet.INTERNAL_BET_ID.toString())
										this.removeFromConcernedUser(bet)
									} else if (payload.STATUS === BetTickerDatabaseNotificationStatus.MATCHED) {
										this.logger.debug(`[MATCHED] Replacing matched bet in Redis: ${bet.INTERNAL_BET_ID}`)
										await this.removeFromRedis(bet.INTERNAL_BET_ID.toString())
										await this.addToRedis(bet)
										this.removeFromConcernedUser(bet)
										this.sendToConcernedUser(bet)
									}
								}
							})
						}
					} catch (err) {
						this.logger.error('Error handling notification:', err)
					}
				})()
			})

			await this.client.query(`LISTEN ${BET_TICKER_NOTIFICATION_KEY_NAME}`)
		} catch (err) {
			console.log(err)
			process.exit()
		}
	}

	private betLocks = new Map<string, Promise<void>>()

	async lockBet<T>(betId: string, fn: () => Promise<T>): Promise<T> {
		const previous = this.betLocks.get(betId) ?? Promise.resolve()

		let resolveNext: () => void
		const next = new Promise<void>((res) => (resolveNext = res))
		this.betLocks.set(
			betId,
			previous.then(() => next),
		)

		try {
			await previous
			return await fn()
		} finally {
			resolveNext()
			if (this.betLocks.get(betId) === next) {
				this.betLocks.delete(betId)
			}
		}
	}

	onModuleDestroy() {
		console.log('BetTickerService shutting down. Cleaning up SSE streams...')
		// eslint-disable-next-line @typescript-eslint/no-unused-vars
		for (const [userId, stream] of this.userStreams.entries()) {
			stream.complete()
		}
		this.userStreams.clear()
		this.filterData.clear()
	}

	subscribeToBetTickerData(sseOnConnectionDto: SSEOnConnectionDto): Observable<{ data: IBetTickerResponseData }> {
		console.log('this is subscribing to new ' + sseOnConnectionDto.uniqueId)
		const { userId, uniqueId } = sseOnConnectionDto
		const streamKey = `${uniqueId}`
		if (!this.userStreams.has(streamKey)) {
			const userSubject = new Subject<{ data: IBetTickerResponseData }>()
			this.userStreams.set(streamKey, userSubject)
			this.onSSEConnection(userId, streamKey) // Initialize filters/bets
			// setTimeout(() => {
			// 	userSubject.complete()
			// 	this.userStreams.delete(streamKey)
			// 	console.log(`SSE stream auto-closed: ${streamKey}`)
			// }, 100000)
		}

		const userStream$ = this.userStreams.get(streamKey).asObservable()
		return new Observable<{ data: IBetTickerResponseData }>((subscriber) => {
			// eslint-disable-next-line @typescript-eslint/no-unused-vars
			const subscription = userStream$.subscribe(subscriber)

			return () => {
				this.logger.log(`SSE client disconnected: ${streamKey}`)
				this.cleanupUserStream(streamKey)
			}
		})
	}
	private cleanupUserStream(streamKey: string): void {
		const userStream = this.userStreams.get(streamKey)
		if (userStream) {
			userStream.complete()
			this.userStreams.delete(streamKey)
			this.logger.log(`Cleaned up stale SSE connection for user ${streamKey}`)
		}
	}

	private async onSSEConnection(userId: string, streamKey: string) {
		this.filterData.set(userId, null)
		try {
			const [streamUserId] = streamKey.split('-')
			let cursor = '0'
			const batchSize = 20

			const userStream = this.userStreams.get(streamKey)
			if (!userStream) {
				this.logger.warn(`No user stream found for key ${streamKey}`)
				return
			}

			do {
				const [nextCursor, keys] = await this.redisClient.scan(cursor, 'MATCH', 'bet_ticker_*', 'COUNT', batchSize)
				cursor = nextCursor
				if (keys.length === 0) continue
				const betsJsonArray = await this.redisClient.mget(...keys)
				const filteredBets: IBetTickerBet[] = []

				for (const betJson of betsJsonArray) {
					if (!betJson) continue
					const bet: IBetTickerBet = JSON.parse(betJson)
					const userIds =
						bet.USER_IDS?.replace(/[{}]/g, '')
							.split(',')
							.map((id) => id.trim()) || []
					if (userIds.includes(streamUserId)) {
						filteredBets.push(bet)
					}
				}

				if (filteredBets.length > 0) {
					const filterData: IBetTickerFilterData = this.generateFilterData(JSON.parse(JSON.stringify(filteredBets)))
					this.logger.log(`Sending incremental filter data to user ${streamUserId}: ${JSON.stringify(filterData)}`)
					userStream.next({
						data: {
							userId: streamUserId,
							bets: [],
							responseType: BetTickerResponseType.FILTERS,
							filterData,
							changeType: ChangeType.ADD,
						},
					})
				}
			} while (cursor !== '0')
		} catch (err) {
			this.logger.error('Error in onSSEConnection:', err)
		}
	}

	async updateFilters(userId: string, uniqueId: string, filters: IBetsFilters) {
		const streamKey = `${uniqueId}`
		this.filterData.set(streamKey, filters)

		try {
			let cursor = '0'
			const batchSize = 20

			let userStream = this.userStreams.get(streamKey)

			if (!userStream) {
				const sseOnConnectionDto = new SSEOnConnectionDto()
				sseOnConnectionDto.userId = userId
				sseOnConnectionDto.uniqueId = uniqueId
				this.subscribeToBetTickerData(sseOnConnectionDto)
				userStream = this.userStreams.get(streamKey)

				if (!userStream) {
					this.logger.error(`Failed to initialize stream for ${streamKey}`)
					return 'Failed to initialize stream'
				}
			}

			// If market PNL filters are provided → send INITIAL_PNLS first
			if (filters && filters.marketPnlFilters) {
				const allPnlUpdates = await this.calculateMarketPNLs(userId, filters.marketPnlFilters)

				userStream.next({
					data: {
						userId,
						responseType: BetTickerResponseType.INITIAL_PNLS,
						bets: [],
						initialPnls: allPnlUpdates,
						filterData: null,
						changeType: ChangeType.ADD,
					},
				})
			}

			do {
				// Scan keys in batches
				const [nextCursor, keys] = await this.redisClient.scan(cursor, 'MATCH', 'bet_ticker_*', 'COUNT', batchSize)
				cursor = nextCursor

				if (keys.length === 0) continue

				const betsJsonArray = await this.redisClient.mget(...keys)

				const filteredBets: IBetTickerBet[] = []
				for (const betJson of betsJsonArray) {
					if (!betJson) continue
					const bet: IBetTickerBet = JSON.parse(betJson)
					const userIds =
						bet.USER_IDS?.replace(/[{}]/g, '')
							.split(',')
							.map((id) => id.trim()) || []

					const userMatch = userIds.includes(userId)
					const sportMatch = !filters.sportName || bet.SPORT_NAME === filters.sportName
					const leagueMatch = !filters.leagueName || bet.LEAGUE_NAME === filters.leagueName
					const eventMatch = !filters.eventName || bet.EVENT_NAME === filters.eventName
					const marketMatch = !filters.marketName || filters.marketName === 'ALL' || bet.MARKET_NAME === filters.marketName

					if (filters.betStatus === 'ALL') {
						if (userMatch && sportMatch && leagueMatch && eventMatch && marketMatch) {
							filteredBets.push(bet)
						}
					} else {
						const statusMatch = bet.BET_STATUS === filters.betStatus
						if (userMatch && sportMatch && leagueMatch && eventMatch && marketMatch && statusMatch) {
							filteredBets.push(bet)
						}
					}
				}

				if (filteredBets.length > 0) {
					this.logger.log(`Sending batch of ${filteredBets.length} bets to user ${userId}`)

					userStream.next({
						data: {
							userId,
							responseType: BetTickerResponseType.BETS,
							bets: filteredBets,
							filterData: null,
							changeType: ChangeType.ADD,
						},
					})
				}
			} while (cursor !== '0')

			return 'Filter applied successfully'
		} catch (err) {
			this.logger.error('Error in updateFilters:', err)
			return 'Error applying filter'
		}
	}

	private async calculateMarketPNLs(userId: string, markets: IMarketFilter[]): Promise<ILivePnlRes[]> {
		const pnlPromises: Promise<ILivePnlRes[]>[] = []
		for (const market of markets) {
			const selectionIds = this.normalizeSelectionIds(market.SELECTION_ID)

			if (selectionIds.length === 0) {
				pnlPromises.push(
					this.calculateSinglePNL({
						data: {
							userId,
							marketId: market.MARKET_ID,
							bettingType: market.BETTING_TYPE,
							providerId: market.PROVIDER_ID,
							provider: market.PROVIDER,
							serviceId: market.SERVICE_ID,
							selectionId: 0,
						},
					}),
				)
				continue
			}

			// Create requests for each selection ID
			for (const selectionId of selectionIds) {
				pnlPromises.push(
					this.calculateSinglePNL({
						data: {
							userId,
							marketId: market.MARKET_ID,
							bettingType: market.BETTING_TYPE,
							providerId: market.PROVIDER_ID,
							provider: market.PROVIDER,
							serviceId: market.SERVICE_ID,
							selectionId,
						},
					}),
				)
			}
		}
		const pnlResults = await Promise.all(pnlPromises)
		return pnlResults.flat()
	}

	private async calculateSinglePNL({ data }: { data: ISinglePNL }): Promise<ILivePnlRes[]> {
		const { userId, marketId, bettingType, providerId, provider = 'BF', serviceId, selectionId } = data
		if (!marketId || !bettingType) {
			this.logger.error('Invalid PNL request parameters:', { marketId, bettingType })
			return []
		}

		const pnlRequest: ILivePnlReq = {
			MARKET_ID: marketId,
			SELECTION_ID: selectionId,
			BETTING_TYPE: bettingType,
			PROVIDER_ID: providerId || '0',
			PROVIDER: provider,
			USER_ID: userId,
		}

		try {
			const res = await this.getLivePnl(pnlRequest)

			if (!res?.data?.result?.length) {
				return []
			}

			return res.data.result.map((item) => ({
				...item,
				MARKET_ID: marketId,
				SERVICE_ID: serviceId,
				PROVIDER_ID: providerId,
				SELECTION_ID: selectionId,
			}))
		} catch (error) {
			this.logger.error(`PNL calculation failed for market ${marketId}:`, error)
			return []
		}
	}

	private normalizeSelectionIds(selectionId: number | number[] | undefined): number[] {
		if (selectionId === undefined || selectionId === null) {
			return []
		}
		return Array.isArray(selectionId) ? selectionId.filter((id) => id !== undefined && id !== null) : [selectionId]
	}

	private generateFilterData(bets: IBetTickerBet[]): IBetTickerFilterData {
		const sportNames = new Set<string>()
		const betStatuses = new Set<string>()
		const market: IBetTickerFilterDataMarketName[] = []
		const event: IBetTickerFilterDataEventName[] = []
		const league: IBetTickerFilterDataLeagueName[] = []
		const seen = new Set<string>()

		// a map to track which paths actually have bets
		const validPaths = new Map<string, boolean>()

		const processBet = (bet: IBetTickerBet) => {
			const sportKey = bet.SPORT_NAME
			const leagueKey = `${bet.SPORT_NAME}|${bet.LEAGUE_NAME}`
			const eventKey = `${bet.SPORT_NAME}|${bet.LEAGUE_NAME}|${bet.EVENT_NAME}`
			const marketKey = `${bet.SPORT_NAME}|${bet.LEAGUE_NAME}|${bet.EVENT_NAME}|${bet.MARKET_NAME}`

			validPaths.set(sportKey, true)
			validPaths.set(leagueKey, true)
			validPaths.set(eventKey, true)
			validPaths.set(marketKey, true)

			betStatuses.add(bet.BET_STATUS)

			const eventName = bet.EVENT_NAME
			const eventId = bet.EVENT_ID
			const marketId = bet.MARKET_ID
			const marketName = bet.MARKET_NAME
			const marketUniqueKey = `${eventName}::${marketName}`

			const leagueName = bet.LEAGUE_NAME
			const sportName = bet.SPORT_NAME
			const leagueUniqueKey = `${leagueName}::${sportName}`
			const eventUniqueKey = `${eventName}::${leagueName}`

			if (!seen.has(marketUniqueKey) && validPaths.get(marketKey)) {
				seen.add(marketUniqueKey)
				market.push({ name: marketName, eventName, marketId })
			}

			if (!seen.has(leagueUniqueKey)) {
				seen.add(leagueUniqueKey)
				league.push({ name: leagueName, sportName })
			}

			if (!seen.has(eventUniqueKey)) {
				seen.add(eventUniqueKey)
				event.push({ name: eventName, leagueName, sportName, eventId })
			}

			sportNames.add(sportName)
		}

		bets.forEach((bet) => {
			if (Array.isArray(bet)) {
				bet.forEach(processBet)
			} else {
				processBet(bet)
			}
		})

		// filter out any items that don't have complete paths with bets
		const filteredLeague = league.filter((l) => validPaths.has(`${l.sportName}|${l.name}`))

		const filteredEvent = event.filter((e) => validPaths.has(`${e.sportName}|${e.leagueName}|${e.name}`))

		const filteredMarket = market.filter((m) => {
			const event = filteredEvent.find((e) => e.name === m.eventName)
			if (!event) return false
			return validPaths.has(`${event.sportName}|${event.leagueName}|${event.name}|${m.name}`)
		})

		// Filter sports to only those with valid leagues
		const filteredSports = Array.from(sportNames).filter((sportName) => filteredLeague.some((l) => l.sportName === sportName))

		return {
			sportNames: filteredSports,
			leagueNames: filteredLeague,
			eventNames: filteredEvent,
			marketNames: filteredMarket,
			betStatuses: Array.from(betStatuses),
		}
	}

	private async getAllBets() {
		return axios.get<IApiResponse<IBetTickerBet[]>>(`${this.configService.get<string>('API_SERVER_URL')}/v1/api/betticker/bets`)
	}

	private async getBetById(betId: string) {
		return axios.get<IApiResponse<any>>(`${this.configService.get<string>('API_SERVER_URL')}/v1/api/betticker/bet/${betId}`)
	}

	private async getLivePnl(data: ILivePnlReq) {
		return axios.post<IApiResponse<ILivePnlRes[]>>(`${this.configService.get<string>('API_SERVER_URL')}/v1/api/reports/live_detail`, data)
	}

	private async addToRedis(bet: IBetTickerBet): Promise<void> {
		const key = `bet_ticker_${bet.INTERNAL_BET_ID}`
		await this.redisClient.set(key, JSON.stringify(bet))
	}

	private async removeFromRedis(internalBetId: string): Promise<void> {
		const key = `bet_ticker_${internalBetId}`
		await this.redisClient.del(key)
	}

	private async getBetFromRedis(betId: string): Promise<IBetTickerBet | null> {
		const redisKey = `bet_ticker_${betId}`
		const cachedValue = await this.redisClient.get(redisKey)
		if (cachedValue) {
			try {
				const bet = JSON.parse(cachedValue) as IBetTickerBet
				return bet
			} catch (err) {
				this.logger.error(`Error parsing Redis value for key ${redisKey}:`, err)
				return null
			}
		} else {
			this.logger.debug(`Bet not found in Redis for key ${redisKey}`)
			return null
		}
	}

	private sendToConcernedUser(bet: IBetTickerBet): void {
		const clonedBet = JSON.parse(JSON.stringify(bet))
		console.log('this is sendToConcernedUser ' + JSON.stringify(clonedBet))

		const userIds =
			clonedBet.USER_IDS?.replace(/[{}]/g, '')
				.split(',')
				.map((id) => id.trim()) || []

		this.userStreams.forEach((userStream, streamKey) => {
			const [userId] = streamKey.split('-')
			const filters = this.filterData.get(streamKey)
			const isUserIncluded = userIds.includes(userId)

			if (!isUserIncluded || !userStream) return

			// 1. Send PNL update asynchronously without blocking
			this.sendPnlUpdate(userId, userStream, clonedBet)

			// 2. Process filter conditions and send appropriate data
			this.processFilterConditions(userId, userStream, clonedBet, filters)
		})
	}

	private async sendPnlUpdate(userId: string, userStream: Subject<any>, bet: IBetTickerBet) {
		try {
			const res = await this.getLivePnl({
				MARKET_ID: bet.MARKET_ID,
				SELECTION_ID: bet.BETTING_TYPE === 'LINE' ? bet.SELECTION_ID : 0,
				BETTING_TYPE: bet.BETTING_TYPE,
				PROVIDER: bet.PROVIDER,
				PROVIDER_ID: bet.PROVIDER_ID,
				USER_ID: userId,
			})

			const enrichedPnlUpdate = res.data.result.map((item) => ({
				...item,
				MARKET_ID: bet.MARKET_ID,
				PROVIDER_ID: bet.PROVIDER_ID,
				SELECTION_ID: bet.SELECTION_ID,
			}))

			userStream.next({
				data: {
					userId,
					bets: [bet],
					filterData: null,
					pnlUpdate: enrichedPnlUpdate,
					changeType: ChangeType.UPDATE,
					responseType: BetTickerResponseType.PNL_UPDATE,
				},
			})
		} catch (error) {
			this.logger.error('Error sending PNL update:', error)
		}
	}

	private processFilterConditions(userId: string, userStream: Subject<any>, bet: IBetTickerBet, filters?: IBetsFilters) {
		if (!filters) {
			// Send filter data when no specific filters are set
			userStream.next({
				data: {
					userId,
					bets: [],
					responseType: BetTickerResponseType.FILTERS,
					filterData: this.generateFilterData([bet]),
					changeType: ChangeType.ADD,
				},
			})
			return
		}

		const marketMatch = !filters.marketName || filters.marketName === 'ALL' || bet.MARKET_NAME === filters.marketName

		const statusMatch = filters.betStatus === 'ALL' || bet.BET_STATUS === filters.betStatus

		const sportMatch = !filters.sportName || bet.SPORT_NAME === filters.sportName

		const leagueMatch = !filters.leagueName || bet.LEAGUE_NAME === filters.leagueName

		const eventMatch = !filters.eventName || bet.EVENT_NAME === filters.eventName

		if (sportMatch && leagueMatch && eventMatch && marketMatch && statusMatch) {
			userStream.next({
				data: {
					userId,
					bets: [bet],
					responseType: BetTickerResponseType.BOTH,
					filterData: this.generateFilterData([bet]),
					changeType: ChangeType.ADD,
				},
			})
		} else {
			// Send filter data when bet doesn't match current filters
			userStream.next({
				data: {
					userId,
					bets: [],
					responseType: BetTickerResponseType.FILTERS,
					filterData: this.generateFilterData([bet]),
					changeType: ChangeType.ADD,
				},
			})
		}
	}

	private removeFromConcernedUser(bet: IBetTickerBet) {
		const clonedBet = JSON.parse(JSON.stringify(bet))

		console.log('this is the removeFromConcernedUser: ' + JSON.stringify(clonedBet))

		const userIds =
			clonedBet.USER_IDS?.replace(/[{}]/g, '')
				.split(',')
				.map((id) => id.trim()) || []

		this.userStreams.forEach((userStream, streamKey) => {
			const [userId] = streamKey.split('-')
			const filters = this.filterData.get(streamKey)

			const isUserIncluded = userIds.includes(userId)

			if (filters) {
				if (
					isUserIncluded &&
					clonedBet.SPORT_NAME === filters.sportName &&
					clonedBet.LEAGUE_NAME === filters.leagueName &&
					clonedBet.EVENT_NAME === filters.eventName &&
					clonedBet.MARKET_NAME === filters.marketName
				) {
					console.log('entered removeFromConcernedUser for userId:', userId)
					if (userStream) {
						userStream.next({
							data: {
								userId,
								bets: [clonedBet],
								responseType: BetTickerResponseType.BETS,
								filterData: null,
								changeType: ChangeType.REMOVE,
							},
						})
					}
				}
			}
		})
	}
}
