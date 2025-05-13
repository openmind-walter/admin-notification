import { Controller, Get, MessageEvent, Param, Query, Req, Res, Sse } from '@nestjs/common'
import { Request, Response } from 'express'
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
	// @Sse(':userId/:uniqueId')
	// subscribeToNotification(@Param('userId') userId: string, @Param('uniqueId') uniqueId: string, @Query('token') token: string): Observable<MessageEvent> {
	// 	console.log('Token received:', token)
	// 	const sseOnConnectionDto = new SSEOnConnectionDto()
	// 	sseOnConnectionDto.userId = userId
	// 	sseOnConnectionDto.uniqueId = uniqueId
	// 	return this.betTickerService.subscribeToBetTickerData(sseOnConnectionDto)
	// }
	@Sse(':userId/:uniqueId')
	subscribeToNotification(
		@Param('userId') userId: string,
		@Param('uniqueId') uniqueId: string,
		@Query('token') token: string,
		@Req() req: Request,
		@Res() res: Response,
	): Observable<MessageEvent> {
		console.log('Token received:', token)
		res.set({
			'Content-Type': 'text/event-stream',
			'Cache-Control': 'no-cache',
			Connection: 'keep-alive',
			'X-Accel-Buffering': 'no', // Optional: disables buffering for Nginx
		})

		const sseOnConnectionDto = new SSEOnConnectionDto()
		sseOnConnectionDto.userId = userId
		sseOnConnectionDto.uniqueId = uniqueId

		const observable = this.betTickerService.subscribeToBetTickerData(sseOnConnectionDto)
		// Subscribe to the Observable and stream events to client
		const subscription = observable.subscribe((event: MessageEvent) => {
			res.write(`data: ${JSON.stringify(event.data)}\n\n`)
		})

		// Cleanup on client disconnect
		req.on('close', () => {
			console.log(`SSE connection closed for user ${userId}`)
			subscription.unsubscribe()
			res.end()
		})
		return observable //this.betTickerService.subscribeToBetTickerData(sseOnConnectionDto)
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
