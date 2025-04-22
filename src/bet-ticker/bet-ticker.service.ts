import { Cache, CACHE_MANAGER } from '@nestjs/cache-manager'
import { Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import axios from 'axios'
import { Client } from 'pg'
import { filter, Subject } from 'rxjs'

import { IApiResponse } from '../shared/interfaces/api-response.interface'
import SSEOnConnectionDto from './dto/sse-on-connection.dto'
import { IBetTickerBet } from './interfaces/bet-ticker-bet.interface'
import { IBetTickerFilterData } from './interfaces/bet-ticker-filter-data.interface'
import { IBetsFilters } from './interfaces/bet-ticker-filters.interface'
import { BetTickerResponseType, IBetTickerResponseData } from './interfaces/bet-ticker-response-data.interface'

@Injectable()
export class BetTickerService implements OnModuleInit {
	/**
	 * This will hold the filter data that is applied from the frontend.
	 * The key is the user's ID.
	 * The values is a Record object with filter type as key and filter value as value.
	 */
	filterData = new Map<string, IBetsFilters | null>()

	/**
	 * This will hold all the data that will then be filtered and returned to the frontend
	 * based on the filter data.
	 * @private
	 */
	private readonly dataToReturn$: Subject<{ data: IBetTickerResponseData }>

	/**
	 * This is the postgres client object
	 * @private
	 */
	private client: Client

	private logger: Logger

	constructor(
		@Inject(CACHE_MANAGER) private cacheManager: Cache,
		private readonly configService: ConfigService,
	) {
		this.logger = new Logger('BetTickerService')
		this.dataToReturn$ = new Subject()
	}

	/**
	 * This will load all currently available bets into Redis
	 */
	async onModuleInit() {
		// Load the initial data to redis
		this.getAllBets()
			.then(async (betsResponse) => {
				const bets = betsResponse.data.result

				await this.cacheManager.set('bet_ticker', bets)
			})
			.catch((err) => {
				this.logger.error(err)
			})

		// Connect to the database and listen for notification(s)
		try {
			this.client = new Client({
				connectionString: this.configService.get<string>('DATABASE_URL'),
			})
			await this.client.connect()

			this.client.on('notification', (notification) => {
				this.logger.debug(`Notification Received: ${notification.payload}`)

				if (notification.payload) {
					// TODO do something with the payload
				}
			})

			// Listen to all the database notification channels
			await this.client.query(`LISTEN bet_ticker`)
		} catch (err) {
			this.logger.error(err)
		}
	}

	/**
	 * This function is responsible for the whole SSE response.
	 * @param sseOnConnectionDto
	 */
	subscribeToBetTickerData(sseOnConnectionDto: SSEOnConnectionDto) {
		this.onSSEConnection(sseOnConnectionDto.userId)

		return this.dataToReturn$.pipe(filter((data) => data.data.userId === sseOnConnectionDto.userId))
	}

	/**
	 * Initiate the filterData variable with empty object using the userID provided.
	 * @param userId
	 */
	onSSEConnection(userId: string) {
		this.filterData.set(userId, null)

		this.cacheManager
			.get<IBetTickerBet[]>('bet_ticker')
			.then((bets) => {
				const filterData: IBetTickerFilterData = this.generateFilterData(bets)

				setTimeout(() => {
					this.dataToReturn$.next({
						data: {
							userId,
							bets: [],
							type: BetTickerResponseType.FILTERS,
							filterData,
						},
					})
				}, 1000)
			})
			.catch((err) => {
				this.logger.error(err)
			})
	}

	/**
	 * Get bets from the internal API
	 */
	async getAllBets() {
		return axios.get<IApiResponse<IBetTickerBet[]>>(`${this.configService.get<string>('INTERNAL_API_URL')}/v1/api/betticker/bets`)
	}

	/**
	 * Generate filter data by fetching unique values for all
	 * @param bets
	 */
	generateFilterData(bets: IBetTickerBet[]): IBetTickerFilterData {
		const sportNames = new Set<string>()
		const leagueNames = new Set<string>()
		const eventNames = new Set<string>()
		const marketNames = new Set<string>()
		const betStatuses = new Set<string>()

		bets.forEach((bet) => {
			sportNames.add(bet.SPORT_NAME)
			leagueNames.add(bet.LEAGUE_NAME)
			eventNames.add(bet.EVENT_NAME)
			marketNames.add(bet.MARKET_NAME)
			betStatuses.add(bet.BET_STATUS)
		})

		return {
			sportNames: Array.from(sportNames),
			leagueNames: Array.from(leagueNames),
			eventNames: Array.from(eventNames),
			marketNames: Array.from(marketNames),
			betStatuses: Array.from(betStatuses),
		}
	}

	/**
	 * Update the filter data of the specified userId
	 * @param userId
	 * @param filters
	 */
	async updateFilters(userId: string, filters: IBetsFilters) {
		this.filterData.set(userId, filters)

		const bets = await this.cacheManager.get<IBetTickerBet[]>('bet_ticker')
		const filteredData = bets.filter(
			(data) =>
				data.USER_IDS.includes(userId) &&
				data.SPORT_NAME === filters.sportName &&
				data.LEAGUE_NAME === filters.leagueName &&
				data.EVENT_NAME === filters.eventName &&
				data.MARKET_NAME === filters.marketName &&
				data.BET_STATUS === filters.betStatus,
		)

		this.dataToReturn$.next({
			data: {
				userId,
				type: BetTickerResponseType.BETS,
				bets: filteredData,
				filterData: null,
			},
		})

		return 'Filter applied successfully'
	}
}
