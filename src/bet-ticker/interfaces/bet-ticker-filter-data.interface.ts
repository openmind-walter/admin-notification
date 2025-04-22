export interface IBetTickerFilterData {
	sportNames: string[]
	leagueNames: string[]
	eventNames: string[]
	marketNames: string[]
	betStatuses: string[]
}

export enum BetStatus {
	MATCHED = 'MATCHED',
	UNMATCHED = 'UNMATCHED',
}
