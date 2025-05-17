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
import { IBetsFilters } from './interfaces/bet-ticker-filters.interface'
import { BetTickerResponseType, ChangeType, IBetTickerResponseData } from './interfaces/bet-ticker-response-data.interface'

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
				keepAlive: true,
				connectionTimeoutMillis: 200000,
			})
			await this.client.connect()
			this.logger.log('PostgreSQL client connected.')
			this.touchActivity()

			this.client.on('notification', (notification) => {
				this.logger.debug(`Notification Payload: ${notification.payload}`)
				this.touchActivity()
				if (notification.payload) {
					const payload = JSON.parse(notification.payload) as IBetTickerDatabaseNotification

					// Get a bet-ticker bet based on the bet ID sent in the notification. Then add it to Redis.
					this.getBetById(payload.INTERNAL_BET_ID.toString())
						.then(async (response) => {
							const bet = response.data.result
							if (payload.STATUS === BetTickerDatabaseNotificationStatus.PENDING) {
								console.log('this is new data' + JSON.stringify(bet))
								await this.addToRedis(bet)
								this.sendToConcernedUser(bet)
							} else if (
								payload.STATUS === BetTickerDatabaseNotificationStatus.SETTLED ||
								payload.STATUS === BetTickerDatabaseNotificationStatus.CANCELLED ||
								payload.STATUS === BetTickerDatabaseNotificationStatus.LAPSED ||
								payload.STATUS === BetTickerDatabaseNotificationStatus.VOID
							) {
								const betsRaw = await this.cacheManager.get<unknown>(BET_TICKER_REDIS_KEY_NAME)
								const flattenBets = (input: any[]): IBetTickerBet[] => {
									const result: IBetTickerBet[] = []
									input.forEach((item) => {
										if (Array.isArray(item)) {
											result.push(...flattenBets(item))
										} else {
											result.push(item)
										}
									})
									return result
								}

								const flatBets = flattenBets(JSON.parse(JSON.stringify(betsRaw ?? [])))

								const idx = flatBets.findIndex((b) => b.INTERNAL_BET_ID === payload.INTERNAL_BET_ID)

								console.log('this is new condition remove data' + JSON.stringify(flatBets[idx]))
								await this.removeFromRedis(payload.INTERNAL_BET_ID.toString())
								this.removeFromConcernedUser(flatBets[idx])
							}
							if (payload.STATUS === BetTickerDatabaseNotificationStatus.MATCHED) {
								console.log('this is new data for MATCHED status' + JSON.stringify(bet))
								await this.updateMatchedBetInRedis(bet)
								this.removeFromConcernedUser(bet)
								this.sendToConcernedUser(bet)
							}
						})
						.catch((err) => {
							this.logger.error(err)
						})
				}
			})

			// Listen to all the database notification channels
			await this.client.query(`LISTEN ${BET_TICKER_NOTIFICATION_KEY_NAME}`)
			this.client.on('error', (err) => {
				this.logger.error('PostgreSQL client error:', err)
				process.exit()
			})

			this.client.on('end', () => {
				this.logger.warn('PostgreSQL connection ended.')
				process.exit(1)
			})

			this.idleCheckInterval = setInterval(() => {
				;(async () => {
					const now = Date.now()
					const idleFor = now - this.lastActivityTime

					if (idleFor > 5 * 60 * 1000) {
						try {
							await this.client.query('SELECT 1')
							this.logger.debug('Idle PostgreSQL connection is alive.')
							this.touchActivity()
						} catch (err) {
							this.logger.error('Idle PostgreSQL health check failed:', err)
							process.exit(1) // use exit code 1 to signal error
						}
					}
				})()
			}, 60 * 1000) // runs every 1 minute
		} catch (err) {
			this.logger.error('unexpected error occured on ng module', err)
			process.exit()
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
			const flattenBets = (input: any[]): IBetTickerBet[] => {
				const result: IBetTickerBet[] = []
				input.forEach((item) => {
					if (Array.isArray(item)) {
						result.push(...flattenBets(item))
					} else {
						result.push(item)
					}
				})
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
		console.log('this is updateFilters' + uniqueId)
		const streamKey = `${uniqueId}`
		this.filterData.set(streamKey, filters)
		const betsRaw = await this.cacheManager.get<IBetTickerBet[]>(BET_TICKER_REDIS_KEY_NAME)
		const flattenBets = (input: any[]): IBetTickerBet[] => {
			const result: IBetTickerBet[] = []
			input.forEach((item) => {
				if (Array.isArray(item)) {
					result.push(...flattenBets(item))
				} else {
					result.push(item)
				}
			})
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

		let userStream = this.userStreams.get(streamKey)
		if (!userStream) {
			const sseOnConnectionDto = new SSEOnConnectionDto()
			sseOnConnectionDto.userId = userId
			sseOnConnectionDto.uniqueId = uniqueId
			this.subscribeToBetTickerData(sseOnConnectionDto)
			userStream = this.userStreams.get(streamKey)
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
			const marketName = bet.MARKET_NAME
			const marketuniqueKey = `${eventName}::${marketName}`

			const leagueName = bet.LEAGUE_NAME
			const sportName = bet.SPORT_NAME
			const leagueuniqueKey = `${leagueName}::${sportName}`

			const eventuniqueKey = `${eventName}::${leagueName}`

			if (!seen.has(marketuniqueKey)) {
				seen.add(marketuniqueKey)
				market.push({ name: marketName, eventName })
			}

			if (!seen.has(leagueuniqueKey)) {
				seen.add(leagueuniqueKey)
				league.push({ name: leagueName, sportName })
			}

			if (!seen.has(eventuniqueKey)) {
				seen.add(eventuniqueKey)
				event.push({ name: eventName, leagueName, sportName })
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
	 * Adds a bet to the Redis cache under the BET_TICKER_KEY_NAME key.
	 *
	 * @param {IBetTickerBet} bet - The bet object to be added to the Redis cache.
	 * @return {Promise<void>} This method does not return a value.
	 */
	private async addToRedis(bet: IBetTickerBet): Promise<void> {
		const existingBets = await this.cacheManager.get<IBetTickerBet[]>(BET_TICKER_REDIS_KEY_NAME)
		await this.cacheManager.set(BET_TICKER_REDIS_KEY_NAME, [...existingBets, bet])
	}

	// Update status for MATCHED only if the bet is already in Redis
	private async updateMatchedBetInRedis(bet: IBetTickerBet): Promise<void> {
		const betsRaw = await this.cacheManager.get<unknown>(BET_TICKER_REDIS_KEY_NAME)
		console.log('this is the flat for updated matches' + JSON.stringify(betsRaw))
		const flattenBets = (input: any[]): IBetTickerBet[] => {
			const result: IBetTickerBet[] = []
			input.forEach((item) => {
				if (Array.isArray(item)) {
					result.push(...flattenBets(item))
				} else {
					result.push(item)
				}
			})
			return result
		}

		const flatBets = flattenBets(JSON.parse(JSON.stringify(betsRaw ?? [])))

		const idx = flatBets.findIndex((b) => b.INTERNAL_BET_ID === bet.INTERNAL_BET_ID)
		if (idx !== -1) {
			flatBets[idx] = {
				...flatBets[idx],
				BET_STATUS: BetTickerDatabaseNotificationStatus.MATCHED,
				MATCHED_ON: bet.MATCHED_ON,
			}

			await this.cacheManager.set(BET_TICKER_REDIS_KEY_NAME, flatBets)
			this.logger.debug(`Updated MATCHED status for bet ID ${bet.INTERNAL_BET_ID}`)
		} else {
			this.logger.warn(`Attempted to mark MATCHED but bet not found in Redis: ${bet.INTERNAL_BET_ID}`)
		}
	}

	/**
	 * Sends the provided bet information to the concerned user based on the applied filters.
	 *
	 * @param {IBetTickerBet} bet - The bet object containing information such as user IDs, sport name, league name, event name, market name, and bet status.
	 * @return {void} This method does not return a value but emits the filtered bet data to the dataToReturn$ observable.
	 */
	private sendToConcernedUser(bet: IBetTickerBet): void {
		console.log('this is sendToConcernedUser' + JSON.stringify(bet))
		// eslint-disable-next-line @typescript-eslint/no-unsafe-call, @typescript-eslint/no-unsafe-member-access
		JSON.parse(JSON.stringify(bet)).forEach((bet: IBetTickerBet) => {
			const userIds =
				bet.USER_IDS?.replace(/[{}]/g, '')
					.split(',')
					.map((id) => id.trim()) || []

			this.userStreams.forEach((userStream, streamKey) => {
				// eslint-disable-next-line @typescript-eslint/no-unused-vars
				const [userId, uniqueId] = streamKey.split('-')
				const filters = this.filterData.get(streamKey)

				const isUserIncluded = userIds.includes(userId)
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
						console.log('this is new filter added' + JSON.stringify(bet))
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
		const existingBets = await this.cacheManager.get<IBetTickerBet[]>(BET_TICKER_REDIS_KEY_NAME)

		console.log('this is existingBets in removeFromRedis' + JSON.stringify(existingBets))
		const updatedBets = existingBets.filter((bet) => {
			if (Array.isArray(bet)) {
				console.log('this is the data to be removed' + JSON.stringify(bet))

				// eslint-disable-next-line @typescript-eslint/no-unsafe-return
				return bet.flat().filter((filterbet) => {
					// eslint-disable-next-line @typescript-eslint/no-unsafe-call, @typescript-eslint/no-unsafe-member-access
					if (filterbet.INTERNAL_BET_ID.toString() !== betId) {
						return filterbet
					}
				})
			} else {
				console.log('this is the data to be removed' + bet.INTERNAL_BET_ID.toString() !== betId + ' ' + JSON.stringify(bet))
				if (bet.INTERNAL_BET_ID.toString() !== betId) {
					console.log('this is the data to be removed inside else true' + JSON.stringify(bet))
					return bet
				}
			}
		})
		await this.cacheManager.set(BET_TICKER_REDIS_KEY_NAME, updatedBets)
	}

	/**
	 * Removes a bet from the users' filtered data based on their filters.
	 * @param bet The bet to be removed
	 */
	private removeFromConcernedUser(bet: IBetTickerBet) {
		console.log('this is the removeFromConcernedUser' + JSON.stringify(bet))

		const userIds =
			bet.USER_IDS?.replace(/[{}]/g, '')
				.split(',')
				.map((id) => id.trim()) || []
		this.userStreams.forEach((userStream, streamKey) => {
			// eslint-disable-next-line @typescript-eslint/no-unused-vars
			const [userId, uniqueId] = streamKey.split('-')
			const filters = this.filterData.get(streamKey)

			const isUserIncluded = userIds.includes(userId)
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
								changeType: ChangeType.REMOVE,
							},
						})
					}
				}
			} else {
				if (
					filters &&
					isUserIncluded &&
					bet.SPORT_NAME === filters.sportName &&
					bet.LEAGUE_NAME === filters.leagueName &&
					bet.EVENT_NAME === filters.eventName &&
					bet.MARKET_NAME === filters.marketName &&
					bet.BET_STATUS === filters.betStatus
				) {
					console.log('this is the removeFromConcernedUser enters the else part' + JSON.stringify(bet))

					if (userStream) {
						userStream.next({
							data: {
								userId,
								bets: [bet],
								responseType: BetTickerResponseType.BOTH,
								filterData: this.generateFilterData(JSON.parse(JSON.stringify([bet]))),
								changeType: ChangeType.REMOVE,
							},
						})
					}
				} else {
					if (
						filters &&
						isUserIncluded &&
						bet.SPORT_NAME === filters.sportName &&
						bet.LEAGUE_NAME === filters.leagueName &&
						bet.EVENT_NAME === filters.eventName &&
						bet.MARKET_NAME === filters.marketName &&
						bet.BET_STATUS === filters.betStatus
					) {
						console.log('this is the removeFromConcernedUser enters the last else part' + JSON.stringify(bet))
						if (userStream && isUserIncluded) {
							userStream.next({
								data: {
									userId,
									bets: [bet],
									responseType: BetTickerResponseType.BOTH,

									filterData: this.generateFilterData(JSON.parse(JSON.stringify([bet]))),
									changeType: ChangeType.REMOVE,
								},
							})
						}
					}
				}
			}
		})
	}
}
