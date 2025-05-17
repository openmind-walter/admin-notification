export interface IBetTickerDatabaseNotification {
	INTERNAL_BET_ID: number
	STATUS: BetTickerDatabaseNotificationStatus
}

export enum BetTickerDatabaseNotificationStatus {
	PENDING = 'PENDING',
	SETTLED = 'SETTLED',
	CANCELLED = 'CANCELLED',
	LAPSED = 'LAPSED',
	VOID = 'VOID',
	MATCHED = 'MATCHED',
}
