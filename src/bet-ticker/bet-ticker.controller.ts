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
	@Sse(':userId')
	subscribeToNotification(@Param() sseOnConnectionDto: SSEOnConnectionDto): Observable<MessageEvent> {
		return this.betTickerService.subscribeToBetTickerData(sseOnConnectionDto)
	}

	/**
	 * Update the filter data to apply for a specified user ID.
	 * @param userId
	 * @param sseFiltersUpdateDto
	 */
	@Get('/filters/:userId')
	updateFilter(@Param('userId') userId: string, @Query() sseFiltersUpdateDto: SseFiltersUpdateDto) {
		const a = this.betTickerService.updateFilters(userId, sseFiltersUpdateDto)
		return a
	}
}
