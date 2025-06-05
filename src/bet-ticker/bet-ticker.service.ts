import { Cache, CACHE_MANAGER } from '@nestjs/cache-manager'
import { Inject, Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import axios from 'axios'
import { Client } from 'pg'
import { Observable, Subject } from 'rxjs'

import { BET_TICKER_NOTIFICATION_KEY_NAME, BET_TICKER_REDIS_KEY_NAME } from '../shared/constants/bet-ticker.constant'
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
	/**
	 * This will hold the filter data applied from the frontend.
	 * The key is the user's ID.
	 * The values is a Record object with filter type as key and filter value as value.
	 */
	filterData = new Map<string, IBetsFilters | null>()

	/**
	 * This will hold all the data that will then be filtered and returned to the frontend
	 * based on the filter data.
	 * @private
	 */
	private readonly userStreams = new Map<string, Subject<{ data: IBetTickerResponseData }>>()

	/**
	 * This is the postgres client object
	 * @private
	 */
	private client: Client

	private logger: Logger
	private keepAliveInterval: NodeJS.Timeout
	private idleCheckInterval: NodeJS.Timeout
	private lastActivityTime = Date.now()

	constructor(
		@Inject(CACHE_MANAGER) private cacheManager: Cache,
		private readonly configService: ConfigService,
	) {
		this.logger = new Logger('BetTickerService')
	}

	private touchActivity() {
		this.lastActivityTime = Date.now()
	}

	/**
	 * This will load all currently available bets into Redis
	 */
	async onModuleInit() {
		try {
			await this.cacheManager.del(BET_TICKER_REDIS_KEY_NAME)
			this.logger.log(`Cleared Redis cache key: ${BET_TICKER_REDIS_KEY_NAME}`)
			const betsResponse = await this.getAllBets()
			const bets = betsResponse.data.result
			await this.cacheManager.set(BET_TICKER_REDIS_KEY_NAME, bets)

			// Connect to the database and listen for notification(s)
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
								const bet = response.data.result

								if (payload.STATUS === BetTickerDatabaseNotificationStatus.PENDING) {
									this.logger.debug(`[PENDING] Adding pending bet to Redis: ${payload.INTERNAL_BET_ID}`)
									await this.addToRedis(bet)
									this.sendToConcernedUser(bet)
								} else if (
									payload.STATUS === BetTickerDatabaseNotificationStatus.SETTLED ||
									payload.STATUS === BetTickerDatabaseNotificationStatus.CANCELLED ||
									payload.STATUS === BetTickerDatabaseNotificationStatus.LAPSED ||
									payload.STATUS === BetTickerDatabaseNotificationStatus.VOID
								) {
									this.logger.debug(`[${payload.STATUS}] Removing bet from Redis: ${payload.INTERNAL_BET_ID}`)

									const betsRaw = await this.cacheManager.get<unknown>(BET_TICKER_REDIS_KEY_NAME)

									/* eslint-disable @typescript-eslint/no-unsafe-return */
									const flattenBets = (input: any[]): IBetTickerBet[] =>
										input.flatMap((item) => (Array.isArray(item) ? flattenBets(item) : [item]))
									const flatBets = flattenBets(JSON.parse(JSON.stringify(betsRaw ?? [])))

									const idx = flatBets.findIndex((b) => b.INTERNAL_BET_ID === payload.INTERNAL_BET_ID)
									const betToRemove = flatBets[idx]

									await this.removeFromRedis(payload.INTERNAL_BET_ID.toString())
									if (betToRemove) {
										this.removeFromConcernedUser(betToRemove)
									}
								} else if (payload.STATUS === BetTickerDatabaseNotificationStatus.MATCHED) {
									this.logger.debug(`[MATCHED] Replacing matched bet in Redis: ${payload.INTERNAL_BET_ID}`)
									await this.removeFromRedis(payload.INTERNAL_BET_ID.toString())
									await this.addToRedis(bet)
									this.removeFromConcernedUser(bet)
									this.sendToConcernedUser(bet)
								}
							})
						}
					} catch (err) {
						this.logger.error('Error handling notification:', err)
					}
				})()
			})

			// Listen to all the database notification channels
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
	/**
	 * This function is responsible for the whole SSE response.
	 * @param sseOnConnectionDto
	 */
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
			userStream.complete() // Closes the stream
			this.userStreams.delete(streamKey) // Removes from map
			this.logger.log(`Cleaned up stale SSE connection for user ${streamKey}`)
		}
	}

	/**
	 * Initiate the filterData variable with an empty object using the userID provided.
	 * @param userId
	 */
	private async onSSEConnection(userId: string, streamKey: string) {
		this.filterData.set(userId, null)

		try {
			const [streamUserId] = streamKey.split('-')

			const betsRaw = await this.cacheManager.get<IBetTickerBet[]>(BET_TICKER_REDIS_KEY_NAME)
			const flattenBets = (input: any): IBetTickerBet[] => {
				const result: IBetTickerBet[] = []

				if (input == null) {
					return result
				}
				if (Array.isArray(input)) {
					input.forEach((item) => {
						if (Array.isArray(item)) {
							result.push(...flattenBets(item))
						} else if (item && typeof item === 'object') {
							result.push(item)
						}
					})
				}

				return result
			}

			const flatBets = flattenBets(JSON.parse(JSON.stringify(betsRaw)))

			const filteredBets = flatBets.filter((bet) => {
				const userIds =
					bet.USER_IDS?.replace(/[{}]/g, '')
						.split(',')
						.map((id) => id.trim()) || []
				return userIds.includes(streamUserId)
			})

			const filterData: IBetTickerFilterData = this.generateFilterData(JSON.parse(JSON.stringify(filteredBets)))

			console.log('this is on onSSEConnection ' + JSON.stringify(filteredBets))
			const userStream = this.userStreams.get(streamKey)
			if (userStream) {
				setTimeout(() => {
					userStream.next({
						data: {
							userId: streamUserId,
							bets: [],
							responseType: BetTickerResponseType.FILTERS,
							filterData,
							changeType: ChangeType.ADD,
						},
					})
				}, 1000)
			}
		} catch (err) {
			this.logger.error(err)
		}
	}

	/**
	 * Update the filter data of the specified userId
	 * @param userId
	 * @param filters
	 */
	async updateFilters(userId: string, uniqueId: string, filters: IBetsFilters) {
		const streamKey = `${uniqueId}`
		this.filterData.set(streamKey, filters)
		const betsRaw = await this.cacheManager.get<IBetTickerBet[]>(BET_TICKER_REDIS_KEY_NAME)
		console.log('this is updateFilters' + JSON.stringify(betsRaw))

		const flattenBets = (input: any): IBetTickerBet[] => {
			const result: IBetTickerBet[] = []

			if (input == null) {
				return result
			}
			if (Array.isArray(input)) {
				input.forEach((item) => {
					if (Array.isArray(item)) {
						result.push(...flattenBets(item))
					} else if (item && typeof item === 'object') {
						result.push(item)
					}
				})
			}

			return result
		}
		const flatBets = flattenBets(JSON.parse(JSON.stringify(betsRaw)))

		const filteredBets = flatBets.filter((bet) => {
			const userIds =
				bet.USER_IDS?.replace(/[{}]/g, '')
					.split(',')
					.map((id) => id.trim()) || []

			if (filters.betStatus === 'ALL') {
				return (
					userIds.includes(userId) &&
					bet.SPORT_NAME === filters.sportName &&
					bet.LEAGUE_NAME === filters.leagueName &&
					bet.EVENT_NAME === filters.eventName &&
					bet.MARKET_NAME === filters.marketName
				)
			} else {
				return (
					userIds.includes(userId) &&
					bet.SPORT_NAME === filters.sportName &&
					bet.LEAGUE_NAME === filters.leagueName &&
					bet.EVENT_NAME === filters.eventName &&
					bet.MARKET_NAME === filters.marketName &&
					bet.BET_STATUS === filters.betStatus
				)
			}
		})

		// const eventBets = (betsRaw || []).filter((bet) => +bet.EVENT_ID === +filters.eventId)
		let userStream = this.userStreams.get(streamKey)

		if (!userStream) {
			const sseOnConnectionDto = new SSEOnConnectionDto()
			sseOnConnectionDto.userId = userId
			sseOnConnectionDto.uniqueId = uniqueId
			this.subscribeToBetTickerData(sseOnConnectionDto)
			userStream = this.userStreams.get(streamKey)
			this.logger.error(`Failed to initialize stream for ${streamKey}`)
		}

		if (userStream && filters && filters.marketPnlFilters) {
			const allPnlUpdates = filters.marketPnlFilters ? await this.calculateMarketPNLs(userId, filters.marketPnlFilters) : []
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

		if (userStream) {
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

		return 'Filter applied successfully'
	}

	/**
	 * Calculate PNL for a list of markets
	 * @param userId
	 * @param markets
	 * @private
	 */
	private async calculateMarketPNLs(userId: string, markets: IMarketFilter[]): Promise<ILivePnlRes[]> {
		console.log(markets)
		const pnlPromises: Promise<ILivePnlRes[]>[] = []
		for (const market of markets) {
			pnlPromises.push(
				this.calculateSinglePNL({
					data: {
						userId,
						marketId: market.MARKET_ID,
						bettingType: market.BETTING_TYPE,
						providerId: market.PROVIDER_ID,
						provider: market.PROVIDER,
						serviceId: market.SERVICE_ID,
					},
				}),
			)
		}
		const pnlResults = await Promise.all(pnlPromises)
		return pnlResults.flat()
	}

	/**
	 * Calculate PNL for a single market
	 * @param userId
	 * @param marketId
	 * @param bettingType
	 * @param providerId
	 * @param provider
	 * @private
	 */
	private async calculateSinglePNL({ data }: { data: ISinglePNL }): Promise<ILivePnlRes[]> {
		const { userId, marketId, bettingType, providerId, provider = 'BF', serviceId } = data
		if (!marketId || !bettingType) {
			this.logger.error('Invalid PNL request parameters:', { marketId, bettingType })
			return []
		}

		const pnlRequest: ILivePnlReq = {
			MARKET_ID: marketId,
			SELECTION_ID: 0,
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
			}))
		} catch (error) {
			this.logger.error(`PNL calculation failed for market ${marketId}:`, error)
			return []
		}
	}

	/**
	 * Generate filter data by fetching unique values for all
	 * @param bets
	 */
	private generateFilterData(bets: IBetTickerBet[]): IBetTickerFilterData {
		const sportNames = new Set<string>()
		const betStatuses = new Set<string>()
		const market: IBetTickerFilterDataMarketName[] = []
		const event: IBetTickerFilterDataEventName[] = []
		const league: IBetTickerFilterDataLeagueName[] = []
		const seen = new Set<string>()

		const processBet = (bet: IBetTickerBet) => {
			sportNames.add(bet.SPORT_NAME)
			betStatuses.add(bet.BET_STATUS)
			const eventName = bet.EVENT_NAME
			const eventId = bet.EVENT_ID
			const marketId = bet.MARKET_ID
			const marketName = bet.MARKET_NAME
			const marketuniqueKey = `${eventName}::${marketName}`

			const leagueName = bet.LEAGUE_NAME
			const sportName = bet.SPORT_NAME
			const leagueuniqueKey = `${leagueName}::${sportName}`

			const eventuniqueKey = `${eventName}::${leagueName}`

			if (!seen.has(marketuniqueKey)) {
				seen.add(marketuniqueKey)
				market.push({ name: marketName, eventName, marketId: marketId })
			}

			if (!seen.has(leagueuniqueKey)) {
				seen.add(leagueuniqueKey)
				league.push({ name: leagueName, sportName })
			}

			if (!seen.has(eventuniqueKey)) {
				seen.add(eventuniqueKey)
				event.push({ name: eventName, leagueName, sportName, eventId })
			}
		}

		bets.forEach((bet) => {
			if (Array.isArray(bet)) {
				bet.forEach(processBet)
			} else {
				processBet(bet)
			}
		})

		return {
			sportNames: Array.from(sportNames),
			leagueNames: league,
			eventNames: event,
			marketNames: market,
			betStatuses: Array.from(betStatuses),
		}
	}

	/**
	 * Get bets from the internal API
	 */
	private async getAllBets() {
		return axios.get<IApiResponse<IBetTickerBet[]>>(`${this.configService.get<string>('API_SERVER_URL')}/v1/api/betticker/bets`)
	}

	/**this is enters update filter data
	 * Get bets from the internal API
	 */
	private async getBetById(betId: number | string) {
		return axios.get<IApiResponse<IBetTickerBet>>(`${this.configService.get<string>('API_SERVER_URL')}/v1/api/betticker/bet/${betId}`)
	}

	/**
	 * Get Live PNL from internal API
	 */
	private async getLivePnl(data: ILivePnlReq) {
		return axios.post<IApiResponse<ILivePnlRes[]>>(`${this.configService.get<string>('API_SERVER_URL')}/v1/api/reports/live_detail`, data)
	}

	/**
	 * Adds a bet to the Redis cache under the BET_TICKER_KEY_NAME key.
	 *
	 * @param {IBetTickerBet} bet - The bet object to be added to the Redis cache.
	 * @return {Promise<void>} This method does not return a value.
	 */
	private async addToRedis(bet: IBetTickerBet): Promise<void> {
		const existingBets = await this.cacheManager.get<IBetTickerBet[]>(BET_TICKER_REDIS_KEY_NAME)
		await this.cacheManager.set(BET_TICKER_REDIS_KEY_NAME, [...existingBets, bet])
	}

	/**
	 * Sends the provided bet information to the concerned user based on the applied filters.
	 *
	 * @param {IBetTickerBet} bet - The bet object containing information such as user IDs, sport name, league name, event name, market name, and bet status.
	 * @return {void} This method does not return a value but emits the filtered bet data to the dataToReturn$ observable.
	 */
	private sendToConcernedUser(bet: IBetTickerBet): void {
		// eslint-disable-next-line @typescript-eslint/no-unsafe-assignment
		const betArray: IBetTickerBet[] = Array.isArray(bet) ? JSON.parse(JSON.stringify(bet)) : [JSON.parse(JSON.stringify(bet))]
		console.log('this is sendToConcernedUser' + JSON.stringify(bet))
		betArray.forEach((bet: IBetTickerBet) => {
			const userIds =
				bet.USER_IDS?.replace(/[{}]/g, '')
					.split(',')
					.map((id) => id.trim()) || []

			this.userStreams.forEach((userStream, streamKey) => {
				// eslint-disable-next-line @typescript-eslint/no-unused-vars
				const [userId, uniqueId] = streamKey.split('-')
				const filters = this.filterData.get(streamKey)

				const isUserIncluded = userIds.includes(userId)

				if (isUserIncluded) {
					this.getLivePnl({
						MARKET_ID: bet.MARKET_ID,
						SELECTION_ID: 0,
						BETTING_TYPE: bet.BETTING_TYPE,
						PROVIDER: bet.PROVIDER,
						PROVIDER_ID: bet.PROVIDER_ID,
						USER_ID: userId,
					}).then((res) => {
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
					})
				}

				if (filters && filters.betStatus === 'ALL') {
					if (
						isUserIncluded &&
						bet.SPORT_NAME === filters.sportName &&
						bet.LEAGUE_NAME === filters.leagueName &&
						bet.EVENT_NAME === filters.eventName &&
						bet.MARKET_NAME === filters.marketName
					) {
						if (userStream) {
							userStream.next({
								data: {
									userId,
									bets: [bet],
									responseType: BetTickerResponseType.BOTH,
									filterData: this.generateFilterData(JSON.parse(JSON.stringify([bet]))),
									changeType: ChangeType.ADD,
								},
							})
						}
					}
				} else {
					if (
						filters &&
						isUserIncluded &&
						bet.SPORT_NAME.trim() === filters.sportName.trim() &&
						bet.LEAGUE_NAME.trim() === filters.leagueName.trim() &&
						bet.EVENT_NAME.trim() === filters.eventName.trim() &&
						bet.MARKET_NAME.trim() === filters.marketName.trim() &&
						bet.BET_STATUS.trim() === filters.betStatus.trim()
					) {
						if (userStream) {
							userStream.next({
								data: {
									userId,
									bets: [bet],
									responseType: BetTickerResponseType.BOTH,
									filterData: this.generateFilterData(JSON.parse(JSON.stringify([bet]))),
									changeType: ChangeType.ADD,
								},
							})
						}
					} else {
						if (userStream && isUserIncluded) {
							console.log('this is new filter added on userstream' + JSON.stringify(bet))
							userStream.next({
								data: {
									userId,
									bets: [],
									responseType: BetTickerResponseType.FILTERS,
									filterData: this.generateFilterData(JSON.parse(JSON.stringify([bet]))),
									changeType: ChangeType.ADD,
								},
							})
						}
					}
				}
			})
		})
	}

	/**
	 * Removes a bet from the users' filtered data based on their filters.
	 * @param betId bet ID of the bet to be removed
	 * @return {Promise<void>} This method does not return a value.
	 */
	private async removeFromRedis(betId: string): Promise<void> {
		const existingBets = await this.cacheManager.get<any[]>(BET_TICKER_REDIS_KEY_NAME)

		if (!Array.isArray(existingBets)) {
			console.warn('Bets data is not an array.')
			return
		}
		/* eslint-disable @typescript-eslint/no-unsafe-assignment, @typescript-eslint/no-unsafe-return */
		const flatBets: IBetTickerBet[] = existingBets.flatMap((item) => (Array.isArray(item) ? item : [item]))
		const updatedBets = flatBets.filter((bet) => bet.INTERNAL_BET_ID.toString() !== betId)
		await this.cacheManager.set(BET_TICKER_REDIS_KEY_NAME, updatedBets)
	}

	/**
	 * Removes a bet from the users' filtered data based on their filters.
	 * @param bet The bet to be removed
	 */
	private removeFromConcernedUser(bet: IBetTickerBet | IBetTickerBet[]) {
		const betArray: IBetTickerBet[] = Array.isArray(bet) ? JSON.parse(JSON.stringify(bet)) : [JSON.parse(JSON.stringify(bet))]

		console.log('this is the removeFromConcernedUser: ' + JSON.stringify(betArray))

		betArray.forEach((bet: IBetTickerBet) => {
			const userIds =
				bet.USER_IDS?.replace(/[{}]/g, '')
					.split(',')
					.map((id) => id.trim()) || []

			this.userStreams.forEach((userStream, streamKey) => {
				const [userId] = streamKey.split('-')
				const filters = this.filterData.get(streamKey)

				const isUserIncluded = userIds.includes(userId)

				if (filters) {
					if (
						isUserIncluded &&
						bet.SPORT_NAME === filters.sportName &&
						bet.LEAGUE_NAME === filters.leagueName &&
						bet.EVENT_NAME === filters.eventName &&
						bet.MARKET_NAME === filters.marketName
					) {
						console.log('entered removeFromConcernedUser for userId:', userId)
						if (userStream) {
							userStream.next({
								data: {
									userId,
									bets: [bet],
									responseType: BetTickerResponseType.BETS,
									filterData: null,
									changeType: ChangeType.REMOVE,
								},
							})
						}
					}
				}
			})
		})
	}
}
