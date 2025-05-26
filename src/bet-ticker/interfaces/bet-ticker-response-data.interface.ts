import { IBetTickerBet } from './bet-ticker-bet.interface'
import { IBetTickerFilterData } from './bet-ticker-filter-data.interface'
import { ILivePnlRes } from './live-pnl.interface'

export interface IBetTickerResponseData {
	userId: string
	responseType: BetTickerResponseType
	bets: IBetTickerBet[]
	filterData: IBetTickerFilterData | null
	pnlUpdate?: ILivePnlRes[]
	initialPnls?: ILivePnlRes[]
	changeType: ChangeType
}

export enum BetTickerResponseType {
	FILTERS = 'FILTERS',
	BETS = 'BETS',
	BOTH = 'BOTH',
	HEARTBEAT = 'HEARTBEAT',
	INITIAL_PNLS = 'INITIAL_PNLS',
	PNL_UPDATE = 'PNL_UPDATE',
}

export enum ChangeType {
	ADD = 'ADD',
	REMOVE = 'REMOVE',
	MODIFY = 'MODIFY',
	UPDATE = 'UPDATE',
}
