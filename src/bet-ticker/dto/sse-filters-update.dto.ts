import { IsOptional, IsString } from 'class-validator'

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
}
