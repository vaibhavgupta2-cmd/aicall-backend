import threading
import time
from typing import Optional, Dict, Any
from loguru import logger

class ConversationStore:
    """
    A thread-safe dictionary that stores conversation data with timestamps and call SIDs.
    Structure: {conversation_id: {timestamp: timestamp_value, callsid: callsid_value}}
    """
    
    def __init__(self, expiry_seconds: int = 600):  # 10 minutes default
        """Initialize the store with expiry time for stale conversations"""
        self.conversations = {}  # Dict of {conversation_id: {timestamp, callsid}}
        self.lock = threading.RLock()
        self.expiry_seconds = expiry_seconds
        
        # Start cleanup thread
        self.cleanup_thread = threading.Thread(target=self._periodic_cleanup, daemon=True)
        self.cleanup_thread.start()
    
    def create_conversation(self, conversation_id: str) -> None:
        """
        Create a new conversation entry with current timestamp
        
        Args:
            conversation_id: The conversation ID to create
        """
        with self.lock:
            current_time = time.time()
            self.conversations[conversation_id] = {
                "timestamp": current_time,
                "callsid": None
            }
            logger.info(f"Created conversation_id {conversation_id} with timestamp {current_time}")
            logger.debug(f"Store now has {len(self.conversations)} conversations")
    
    def update_conversation(self, conversation_id: str, callsid: Optional[str] = None, 
                          update_timestamp: bool = True) -> bool:
        """
        Update an existing conversation with callsid and/or timestamp
        
        Args:
            conversation_id: The conversation ID to update
            callsid: The call SID to store (optional)
            update_timestamp: Whether to update the timestamp (default: True)
            
        Returns:
            True if conversation was updated, False if conversation not found
        """
        with self.lock:
            if conversation_id not in self.conversations:
                logger.warning(f"Conversation_id {conversation_id} not found for update")
                return False
            
            if callsid is not None:
                self.conversations[conversation_id]["callsid"] = callsid
                logger.info(f"Updated conversation_id {conversation_id} with callsid {callsid}")
            
            if update_timestamp:
                self.conversations[conversation_id]["timestamp"] = time.time()
                logger.debug(f"Updated timestamp for conversation_id {conversation_id}")
            
            return True
    
    def get_conversation_by_callsid(self, callsid: str) -> Optional[str]:
        """
        Retrieve conversation ID based on call SID
        
        Args:
            callsid: The call SID to search for
            
        Returns:
            The conversation ID if found, None otherwise
        """
        with self.lock:
            self._clean_expired()
            
            for conversation_id, data in self.conversations.items():
                if data.get("callsid") == callsid:
                    logger.info(f"Found conversation_id {conversation_id} for callsid {callsid}")
                    return conversation_id
            
            logger.warning(f"No conversation found for callsid {callsid}")
            return None
    
    def get_conversation_data(self, conversation_id: str) -> Optional[Dict[str, Any]]:
        """
        Get conversation data by conversation ID
        
        Args:
            conversation_id: The conversation ID to retrieve
            
        Returns:
            Dictionary with timestamp and callsid, or None if not found
        """
        with self.lock:
            self._clean_expired()
            
            if conversation_id in self.conversations:
                return self.conversations[conversation_id].copy()
            
            logger.warning(f"Conversation_id {conversation_id} not found")
            return None
    
    def delete_conversation(self, conversation_id: str) -> bool:
        """
        Delete a conversation record
        
        Args:
            conversation_id: The conversation ID to delete
            
        Returns:
            True if conversation was deleted, False if not found
        """
        with self.lock:
            if conversation_id in self.conversations:
                del self.conversations[conversation_id]
                logger.info(f"Deleted conversation_id {conversation_id}")
                logger.debug(f"Store now has {len(self.conversations)} conversations")
                return True
            
            logger.warning(f"Conversation_id {conversation_id} not found for deletion")
            return False
    
    def cleanup_expired_conversations(self) -> int:
        """
        Remove conversations older than expiry_seconds
        
        Returns:
            Number of conversations removed
        """
        with self.lock:
            initial_count = len(self.conversations)
            self._clean_expired()
            removed_count = initial_count - len(self.conversations)
            
            if removed_count > 0:
                logger.info(f"Cleaned up {removed_count} expired conversations")
            
            return removed_count
    
    def get_all_conversations(self) -> Dict[str, Dict[str, Any]]:
        """
        Get all conversations in the store
        
        Returns:
            Dictionary of all conversation data
        """
        with self.lock:
            self._clean_expired()
            return {k: v.copy() for k, v in self.conversations.items()}
    
    def get_conversation_count(self) -> int:
        """
        Get the number of active conversations
        
        Returns:
            Number of conversations in the store
        """
        with self.lock:
            self._clean_expired()
            return len(self.conversations)
    
    def _clean_expired(self) -> None:
        """Remove expired conversation records from the store"""
        current_time = time.time()
        expired_conversations = [
            conversation_id for conversation_id, data in self.conversations.items()
            if (current_time - data["timestamp"]) > self.expiry_seconds
        ]
        
        for conversation_id in expired_conversations:
            del self.conversations[conversation_id]
            logger.debug(f"Removed expired conversation_id {conversation_id}")
    
    def _periodic_cleanup(self) -> None:
        """Background thread to periodically clean up expired conversations"""
        while True:
            try:
                time.sleep(300)  # Run cleanup every 5 minutes
                self.cleanup_expired_conversations()
            except Exception as e:
                logger.error(f"Error in periodic cleanup: {e}")

# Singleton instance
_conversation_store = None
_singleton_lock = threading.RLock()

def get_conversation_store(expiry_seconds: int = 600) -> ConversationStore:
    """
    Get the singleton instance of the ConversationStore
    
    Args:
        expiry_seconds: Time in seconds after which conversations expire (default: 10 minutes)
        
    Returns:
        The singleton ConversationStore instance
    """
    global _conversation_store
    
    with _singleton_lock:
        if _conversation_store is None:
            _conversation_store = ConversationStore(expiry_seconds=expiry_seconds)
    
    return _conversation_store