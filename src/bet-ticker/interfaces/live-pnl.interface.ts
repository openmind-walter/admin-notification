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

export interface IPnlData {
	marketId: string
	pnlData: Array<{
		CHILD_PNL: string
		RISK: string
		SELECTION_NAME: string
	}>
}
