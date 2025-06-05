export interface IBetTickerFilterData {
	sportNames: string[]
	leagueNames: IBetTickerFilterDataLeagueName[]
	eventNames: IBetTickerFilterDataEventName[]
	marketNames: IBetTickerFilterDataMarketName[]
	betStatuses: string[]
}

export interface IBetTickerFilterDataLeagueName {
	name: string
	sportName: string
}

export interface IBetTickerFilterDataEventName {
	name: string
	leagueName: string
	sportName: string
	eventId: number
}

export interface IBetTickerFilterDataMarketName {
	name: string
	eventName: string
	marketId: string
}
