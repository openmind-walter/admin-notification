import { Transform } from 'class-transformer'
import { IsOptional, IsString } from 'class-validator'

import { IMarketFilter } from '../interfaces/bet-ticker-filters.interface'

export default class SseFiltersUpdateDto {
	@IsString()
	@IsOptional()
	sportName?: string | null

	@IsString()
	@IsOptional()
	leagueName?: string | null

	@IsString()
	@IsOptional()
	eventName?: string | null

	@IsString()
	@IsOptional()
	marketName?: string | null

	@IsString()
	@IsOptional()
	betStatus?: string | null

	@IsString()
	@IsOptional()
	eventId?: string | null

	@IsOptional()
	@Transform(({ value }) => {
		try {
			if (typeof value === 'string') {
				// eslint-disable-next-line @typescript-eslint/no-unsafe-assignment
				const parsed = JSON.parse(value)
				return Array.isArray(parsed) ? (parsed as IMarketFilter[]) : []
			}
			return Array.isArray(value) ? (value as IMarketFilter[]) : []
		} catch (error) {
			console.error(error)
			return []
		}
	})
	marketPnlFilters?: IMarketFilter[] | null
}
