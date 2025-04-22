export const CHANNEL_TO_API_MAP: Record<string, { method: 'POST' | 'GET'; url: string }> = {
	profit_and_loss: {
		method: 'GET',
		url: 'https://api.example.com/profit_and_loss',
	},
	navigation_management: {
		method: 'GET',
		url: 'https://api.example.com/navigation_management',
	},
	bet_ticker: {
		method: 'GET',
		url: 'https://api.example.com/navigation_management',
	},
}
