import { Injectable, OnModuleInit } from '@nestjs/common'
import { filter, Subject } from 'rxjs'

import SSEOnConnectionDto from './dto/sse-on-connection.dto'
import { IBetTickerBet } from './interfaces/bet-ticker-bet.interface'
import { IBetTickerFilterData } from './interfaces/bet-ticker-filter-data.interface'
import { IBetsFilters } from './interfaces/bet-ticker-filters.interface'
import { BetTickerResponseType, IBetTickerResponseData } from './interfaces/bet-ticker-response-data.interface'
import { BET_TICKER_BETS_MOCK } from './mocks/bet-ticker-bets.mock'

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

	constructor() {
		this.dataToReturn$ = new Subject()
	}

	/**
	 * This will load all currently available bets into Redis
	 */
	onModuleInit() {
		// TODO	Implement the initial data load to redis here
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

		const filterData: IBetTickerFilterData = this.generateFilterData(BET_TICKER_BETS_MOCK)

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
	updateFilters(userId: string, filters: IBetsFilters) {
		this.filterData.set(userId, filters)

		// TODO get whole data from Redis instead of using the mock data
		const filteredData = BET_TICKER_BETS_MOCK.filter(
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
