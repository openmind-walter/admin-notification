import { Injectable, Logger, OnModuleInit } from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import { Client } from 'pg'
import { filter, Subject } from 'rxjs'

import { CHANNEL_TO_API_MAP } from '../shared/constants/notification.constant'
import { Notification } from './models/notification.model'

@Injectable()
export class NotificationService implements OnModuleInit {
	private client: Client

	private logger: Logger

	private readonly notification$: Subject<{ data: Notification }>

	constructor(private readonly configService: ConfigService) {
		this.logger = new Logger('NotificationService')
		this.notification$ = new Subject()
	}

	async onModuleInit() {
		try {
			this.client = new Client({
				connectionString: this.configService.get<string>('DATABASE_URL'),
			})
			await this.client.connect()

			this.client.on('notification', (notification) => {
				this.logger.debug(`Notification Received: ${notification.payload}`)

				if (notification.payload) {
					this.notification$.next({
						data: JSON.parse(notification.payload) as Notification,
					})
				}
				// Make an API request based on the channel
				// this.makeApiRequest(notification.channel, notification.payload)
				//   .then((response) => {
				//     if (response.ok) {
				//       // Set the value that will be sent to the frontend
				//       this.notification$.next({
				//         data: JSON.stringify(response),
				//       });
				//     }
				//   })
				//   .catch((err) => {
				//     this.logger.error(err);
				//   });
			})

			// Listen to all the database notification channels
			await this.client.query(
				Object.keys(CHANNEL_TO_API_MAP)
					.map((channel) => `LISTEN ${channel}`)
					.join(';'),
			)
		} catch (err) {
			this.logger.error(err)
		}
	}

	subscribeToNotification(userId: number) {
		return this.notification$.pipe(filter((payload) => payload.data.user_id === userId))
	}

	/**
	 * The trigger will have a channel. E.g. profit_and_loss, navigation_management
	 * Based on the channel type, this function decides what API to call and
	 * sends back its response
	 * @param channel
	 * @param payload
	 */
	makeApiRequest(channel: string, payload?: string) {
		const apiInformation = CHANNEL_TO_API_MAP[channel]

		if (!apiInformation) {
			throw new Error('Invalid Channel')
		}

		return fetch(apiInformation.url, {
			method: apiInformation.method,
			body: JSON.stringify(payload),
		})
	}
}
