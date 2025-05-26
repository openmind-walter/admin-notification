import { Transform } from 'class-transformer'
import { IsOptional, IsString } from 'class-validator'

import { parseMarketFilters } from '../../shared/utils/bet-ticker.utils'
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
	@Transform(({ value }) => parseMarketFilters(value))
	marketPnlFilters?: IMarketFilter[] | null
}
