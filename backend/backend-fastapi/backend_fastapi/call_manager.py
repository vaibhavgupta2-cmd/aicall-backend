from queue import Queue
from loguru import logger
import asyncio
import os
import time
from backend_fastapi.main import process_call
from py_types.api.call import get_calls_from_status,get_next_pending_calls, update_call, get_calls_from_status_and_campaign,update_campaign, get_retry_call_from_id
from py_types import CallStatus
queue_size= os.environ.get("QUEUE_SIZE",20)
queue_size = int(queue_size)

class CallManager:
    def __init__(self):
        self.calls = {}
        self.q = Queue(maxsize=20)
        self.scheduled_tasks = {}  # Track scheduled tasks for each campaign: {campaign_id: task}

    async def remove_call(self, call_id):
        self.calls.pop(call_id, None)
        if(self.q.empty()):
            res = get_next_pending_calls(call_id, queue_size)
            if(len(res) > 0):
                for call in res:
                    self.q.put(call)
            else:
                return 
        
        # Process multiple calls if possible
        tasks = []
        while len(self.calls) < queue_size and not self.q.empty():
            call = self.q.get()
            tasks.append(self.make_call(call))
        
        if tasks:
            await asyncio.gather(*tasks)

    async def make_call(self, call):
        try:
            await process_call(call)
        except Exception as e:
            await self.remove_call(call.uid)
            update_call(
            call.uid,
            status=CallStatus.FAILED,
            failureReason="Malformed Number",
        )
            logger.error(f"[{call.uid}]: Error processing call: {e}")

    async def check_ringing_calls_after_timeout(self, campaign_id: str):
        """
        Background task that runs after 3 minutes to check for RINGING calls
        in a specific campaign and handle them
        """
        logger.info(f"Executing 3-minute timeout check for campaign {campaign_id}")
        
        try:
            # Get all RINGING calls for this campaign
            calls_ring = get_calls_from_status_and_campaign(CallStatus.RINGING, campaign_id)
            
            if calls_ring:
                logger.info(f"Found {len(calls_ring)} RINGING calls for campaign {campaign_id} after 3 minutes")
            
            for call in calls_ring:
                call_id = call.uid
                
                # Remove from active calls dictionary if it exists
                if call_id in self.calls:
                    logger.info(f"[{call_id}]: Removing timed-out RINGING call from active calls dictionary")
                    self.calls.pop(call_id, None)
                
                # Update call status to FAILED
                try:
                    update_call(
                        call_id, 
                        status=CallStatus.FAILED.value, 
                        failureReason="Not Picked up"
                    )
                    logger.info(f"[{call_id}]: Updated RINGING call to FAILED due to 3-minute timeout")
                except Exception as e:
                    logger.error(f"[{call_id}]: Error updating timed-out RINGING call to FAILED: {e}")
                    
        except Exception as e:
            logger.error(f"Error in 3-minute timeout check for campaign {campaign_id}: {e}")
        finally:
            # Remove the completed task from scheduled tasks
            if campaign_id in self.scheduled_tasks:
                update_campaign(campaign_id, status=CallStatus.COMPLETED.value)
                self.scheduled_tasks.pop(campaign_id, None)
                logger.info(f"Completed and removed timeout check task for campaign {campaign_id}")

    def schedule_ringing_timeout_check(self, campaign_id: str):
        """
        Schedule a one-time background task to check for RINGING calls after 3 minutes
        """
        # Cancel any existing task for this campaign
        if campaign_id in self.scheduled_tasks:
            existing_task = self.scheduled_tasks[campaign_id]
            if not existing_task.cancelled():
                existing_task.cancel()
                logger.info(f"Cancelled existing timeout check task for campaign {campaign_id}")
        
        # Schedule new task to run after 3 minutes (180 seconds)
        loop = asyncio.get_event_loop()
        
        async def delayed_check():
            await asyncio.sleep(180)  # Wait for 3 minutes
            await self.check_ringing_calls_after_timeout(campaign_id)
        
        task = loop.create_task(delayed_check())
        self.scheduled_tasks[campaign_id] = task
        
        logger.info(f"Scheduled 3-minute timeout check task for campaign {campaign_id}")
        return task

    async def handleTrigger(self, id: str = None):
        logger.info("Checking calls")

        calls_ring = get_calls_from_status_and_campaign(CallStatus.RINGING,id)

        # Set them to FAILED, and failureReason as "Not Picked up"
        for call in calls_ring:
            call_id = call.uid

            try:
                update_call(
                    call_id, status=CallStatus.FAILED.value, failureReason="Not Picked up"
                )
            except Exception as e:
                logger.error(f"[{call_id}]: Error processing RINGING call: {e}")

        if(self.q.empty()):
            if len(self.calls.keys()) == 0:
                res = []
                if id:
                    res = get_calls_from_status_and_campaign(CallStatus.FAILED, id, queue_size)
                    res.extend(get_calls_from_status_and_campaign(CallStatus.PENDING, id, queue_size))
                else:
                    res = get_calls_from_status(CallStatus.PENDING, queue_size)
                
                # If we have calls to process and this is for a specific campaign,
                # schedule the 3-minute timeout check
                if res and id:
                    self.schedule_ringing_timeout_check(id)
                
                # Create tasks for the first 20 calls
                tasks = []
                for i in range(min(queue_size, len(res))):
                    call = res[i]
                    logger.debug("Making Calls")
                    self.calls[call.uid] = call
                    tasks.append(self.make_call(call))
                
                # Process first 20 calls concurrently
                if tasks:
                    await asyncio.gather(*tasks)
                
                # Queue remaining calls
                for call in res[min(20, len(res)):]:
                    self.q.put(call)
                
                logger.debug("Done making calls!")
            else:
                if id:
                    res = get_calls_from_status_and_campaign(CallStatus.FAILED, id, queue_size)
                    res.extend(get_calls_from_status_and_campaign(CallStatus.PENDING, id, queue_size))
                    
                    # If we have new calls to process, schedule timeout check
                    if res:
                        self.schedule_ringing_timeout_check(id)
                else:
                    res = get_calls_from_status(CallStatus.PENDING, queue_size)
                for call in res:
                    self.q.put(call)

        # Process multiple calls concurrently if there's room
        if len(self.calls.keys()) < queue_size and not self.q.empty():
            tasks = []
            while len(self.calls) < queue_size and not self.q.empty():
                call = self.q.get()
                self.calls[call.uid] = call
                tasks.append(self.make_call(call))
            
            if tasks:
                await asyncio.gather(*tasks)
        
        logger.debug("Reached end of the function")
        return

    async def cancel_scheduled_task(self, campaign_id: str):
        """Cancel a scheduled timeout check task for a campaign"""
        if campaign_id in self.scheduled_tasks:
            task = self.scheduled_tasks[campaign_id]
            if not task.cancelled():
                task.cancel()
            self.scheduled_tasks.pop(campaign_id, None)

    async def shutdown(self):
        """Gracefully shutdown the CallManager and cancel all scheduled tasks"""
        logger.info("Shutting down CallManager...")
        
        # Cancel all scheduled tasks
        for campaign_id, task in self.scheduled_tasks.items():
            if not task.cancelled():
                task.cancel()
                logger.info(f"Cancelled scheduled task for campaign {campaign_id}")
        
        self.scheduled_tasks.clear()
        logger.info("CallManager shutdown complete")

    async def call_retry(self, call_id: str):
        """Retry a failed call"""
        logger.info(f"Retrying call {call_id}...")
        # Implement retry logic here
        call = get_retry_call_from_id(call_id)
        if call:
           self.calls[call.uid] = call
           await self.make_call(call)
        else:
           logger.error(f"Call {call_id} not found for retry")
