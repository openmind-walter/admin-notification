export interface IBetTickerDatabaseNotification {
	INTERNAL_BET_ID: number
	STATUS: BetTickerDatabaseNotificationStatus
}

export enum BetTickerDatabaseNotificationStatus {
	PENDING = 'PENDING',
	SETTLED = 'SETTLED',
}
