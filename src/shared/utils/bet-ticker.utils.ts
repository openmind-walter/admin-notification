import { IMarketFilter } from '../../bet-ticker/interfaces/bet-ticker-filters.interface'

export function parseMarketFilters(value: unknown): IMarketFilter[] | null {
	try {
		if (typeof value === 'string') {
			value = JSON.parse(value)
		}

		return Array.isArray(value) ? (value as IMarketFilter[]) : []
	} catch {
		return []
	}
}
