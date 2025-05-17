import { IBetTickerBet } from './bet-ticker-bet.interface'
import { IBetTickerFilterData } from './bet-ticker-filter-data.interface'

export interface IBetTickerResponseData {
	userId: string
	responseType: BetTickerResponseType
	bets: IBetTickerBet[]
	filterData: IBetTickerFilterData | null
	changeType: ChangeType
}

export enum BetTickerResponseType {
	FILTERS = 'FILTERS',
	BETS = 'BETS',
	BOTH = 'BOTH',
	HEARTBEAT = 'HEARTBEAT',
}

export enum ChangeType {
	ADD = 'ADD',
	REMOVE = 'REMOVE',
	MODIFY = 'MODIFY',
}
