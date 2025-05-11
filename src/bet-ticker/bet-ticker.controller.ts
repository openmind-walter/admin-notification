import { Controller, Get, MessageEvent, Param, Query, Sse } from '@nestjs/common'
import { Observable } from 'rxjs'

import { BetTickerService } from './bet-ticker.service'
import SseFiltersUpdateDto from './dto/sse-filters-update.dto'
import SSEOnConnectionDto from './dto/sse-on-connection.dto'

@Controller('bet-ticker')
export class BetTickerController {
	constructor(private readonly betTickerService: BetTickerService) {}

	/**
	 * Initiate an SSE(Server Sent Event) type connection by specifying a user ID.
	 * @param sseOnConnectionDto
	 */
	@Sse(':userId/:uniqueId')
	subscribeToNotification(@Param('userId') userId: string, @Param('uniqueId') uniqueId: string, @Query('token') token: string): Observable<MessageEvent> {
		console.log('Token received:', token)
		const sseOnConnectionDto = new SSEOnConnectionDto()
		sseOnConnectionDto.userId = userId
		sseOnConnectionDto.uniqueId = uniqueId
		return this.betTickerService.subscribeToBetTickerData(sseOnConnectionDto)
	}

	/**
	 * Update the filter data to apply for a specified user ID.
	 * @param userId
	 * @param sseFiltersUpdateDto
	 */
	@Get('/filters/:userId/:uniqueId')
	updateFilter(
		@Param('userId') userId: string,
		@Param('uniqueId') uniqueId: string,
		@Query() sseFiltersUpdateDto: SseFiltersUpdateDto,
		@Query('token') token: string,
	) {
		console.log('Token received:', token)
		const a = this.betTickerService.updateFilters(userId, uniqueId, sseFiltersUpdateDto)
		return a
	}
}
