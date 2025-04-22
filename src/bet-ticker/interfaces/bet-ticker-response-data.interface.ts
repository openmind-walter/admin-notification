import { IBetTickerBet } from './bet-ticker-bet.interface'
import { IBetTickerFilterData } from './bet-ticker-filter-data.interface'

export interface IBetTickerResponseData {
	userId: string
	type: BetTickerResponseType
	bets: IBetTickerBet[]
	filterData: IBetTickerFilterData | null
}

export enum BetTickerResponseType {
	FILTERS = 'FILTERS',
	BETS = 'BETS',
	BOTH = 'BOTH',
}
