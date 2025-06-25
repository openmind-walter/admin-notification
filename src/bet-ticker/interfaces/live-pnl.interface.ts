export interface ILivePnlReq {
	MARKET_ID: string
	SELECTION_ID: number
	BETTING_TYPE: string
	PROVIDER: string
	PROVIDER_ID: string
	USER_ID: string
}

export interface ILivePnlRes {
	CHILD_PNL: string
	RISK: string
	SELECTION_NAME: string
	MARKET_ID: string
	SELECTION_ID: number
}

export interface ISinglePNL {
	userId: string
	marketId: string
	bettingType: string
	providerId: string
	provider: string
	serviceId: string
	selectionId: number
}
