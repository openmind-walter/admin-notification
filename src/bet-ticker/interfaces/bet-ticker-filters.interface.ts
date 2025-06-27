export interface IBetsFilters {
	sportName?: string | null
	leagueName?: string | null
	eventName?: string | null
	marketName?: string | null
	betStatus?: string | null
	eventId?: string | null
	marketPnlFilters?: IMarketFilter[]
}

export interface IMarketFilter {
	MARKET_ID: string
	BETTING_TYPE: string
	PROVIDER_ID: string
	PROVIDER: string
	SERVICE_ID: string
	SELECTION_ID: number
}
