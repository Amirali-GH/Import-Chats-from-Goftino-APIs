from pydantic import SecretStr, BaseModel, Field
from typing import Any, Dict, Optional, List, Set
import requests
import pyodbc
from pyodbc import Cursor, Connection
import json
import time
from datetime import datetime
import logging
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('goftino_import.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class UserData(BaseModel):
    user_id: str
    name: str = ""
    phone: str = ""
    email: str = ""
    avatar: str = ""
    description: str = ""
    tags: List[str] = Field(default_factory=list)
    metadata: List[Dict[str, Any]] = Field(default_factory=list)
    ip: str = ""
    location: str = ""
    browser: str = ""
    os: str = ""
    is_banned: bool = False
    last_url: str = ""
    last_visit: Optional[str] = None
    first_visit: Optional[str] = None
    page_view: int = 0


class OperatorData(BaseModel):
    id: str
    name: str = "Unknown Operator"
    email: str = ""
    avatar: str = ""
    is_active: bool = True


class ChatData(BaseModel):
    chat_id: str
    user_id: Optional[str] = None
    chat_status: str = ""
    unread_messages: int = 0
    current_owner: List[str] = Field(default_factory=list)
    all_operators: List[str] = Field(default_factory=list)


class MessageData(BaseModel):
    message_id: str
    chat_id: str
    content: str = ""
    type: str = "text"
    sender: Dict[str, str] = Field(default_factory=dict)
    is_seen: bool = False
    file_url: str = ""
    file_name: str = ""
    file_size: str = ""
    date: Optional[str] = None


@dataclass
class Stats:
    chats_processed: int = 0
    messages_processed: int = 0
    users_processed: int = 0
    operators_processed: int = 0
    errors: int = 0


class GoftinoAPI:
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.base_url = "https://api.goftino.com/"
        self.headers = {
            "goftino-key": api_key,
            "Content-Type": "application/json"
        }
        self.session = requests.Session()
        self.session.headers.update(self.headers)
    
    def get_chats(self, page: int = 1, limit: int = 50, status: str = '') -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "page": page,
            "limit": limit
        }
        if status:
            params["status"] = status
        
        try:
            response = self.session.get(
                f"{self.base_url}v1/chats",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            logger.error(f"Error receiving chats: {e}")
            return {}
    
    def get_chat_data(self, chat_id: str, page: int = 1, limit: int = 50) -> Dict[str, Any]:
        params = {
            "chat_id": chat_id,
            "page": page,
            "limit": limit
        }
        
        try:
            response = self.session.get(
                f"{self.base_url}v1/chat_data",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            logger.error(f"Error receiving messages from chat_id={chat_id}: {e}")
            return {}
    
    def get_user_data(self, chat_id: str) -> Dict[str, Any]:
        params = {"chat_id": chat_id}
        
        try:
            response = self.session.get(
                f"{self.base_url}v1/user_data",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            logger.error(f"Error receiving user info for chat_id={chat_id}: {e}")
            return {}
    
    def close(self):
        self.session.close()


class SQLServerManager:
    def __init__(self, connection_string: str):
        self.connection_string = connection_string
        self.conn: Optional[Connection] = None
        self.cursor: Optional[Cursor] = None
        
        self.existing_users: Set[str] = set()
        self.existing_operators: Set[str] = set()
        self.existing_chats: Set[str] = set()
        self.existing_messages: Set[str] = set()
    
    def connect(self) -> bool:
        try:
            self.conn = pyodbc.connect(self.connection_string)
            self.cursor = self.conn.cursor()
            logger.info("Connected to MSSQL successfully")
            self._load_existing_ids()
            return True
        except Exception as e:
            logger.error(f"Error connecting to MSSQL: {e}")
            return False
    
    def _load_existing_ids(self) -> None:
        try:
            self.cursor.execute("SELECT UserID FROM Goftino_Users")
            self.existing_users = {row[0] for row in self.cursor.fetchall()}
            
            self.cursor.execute("SELECT OperatorID FROM Goftino_Operators")
            self.existing_operators = {row[0] for row in self.cursor.fetchall()}
            
            self.cursor.execute("SELECT ChatID FROM Goftino_Chats")
            self.existing_chats = {row[0] for row in self.cursor.fetchall()}
            
            self.cursor.execute("SELECT MessageID FROM Goftino_Messages")
            self.existing_messages = {row[0] for row in self.cursor.fetchall()}
            
            logger.info(f"Loaded existing IDs: {len(self.existing_users)} users, {len(self.existing_operators)} operators, "
                       f"{len(self.existing_chats)} chats, {len(self.existing_messages)} messages")
        except Exception as e:
            logger.error(f"Error loading existing IDs: {e}")
    
    def create_tables(self) -> bool:
        users_table = """
        IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Goftino_Users')
        BEGIN
            CREATE TABLE Goftino_Users (
                UserID NVARCHAR(100) PRIMARY KEY,
                Name NVARCHAR(200),
                Phone NVARCHAR(50),
                Email NVARCHAR(200),
                Avatar NVARCHAR(500),
                Description NVARCHAR(MAX),
                Tags NVARCHAR(MAX),
                Metadata NVARCHAR(MAX),
                IPAddress NVARCHAR(50),
                Location NVARCHAR(100),
                Browser NVARCHAR(100),
                OS NVARCHAR(100),
                IsBanned BIT DEFAULT 0,
                LastURL NVARCHAR(500),
                LastVisit DATETIME,
                FirstVisit DATETIME,
                PageView INT,
                CreatedAt DATETIME DEFAULT GETDATE(),
                UpdatedAt DATETIME DEFAULT GETDATE()
            )
        END
        """
        
        operators_table = """
        IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Goftino_Operators')
        BEGIN
            CREATE TABLE Goftino_Operators (
                OperatorID NVARCHAR(100) PRIMARY KEY,
                Name NVARCHAR(200),
                Email NVARCHAR(200),
                Avatar NVARCHAR(500),
                IsActive BIT DEFAULT 1,
                RawData NVARCHAR(MAX),
                CreatedAt DATETIME DEFAULT GETDATE(),
                UpdatedAt DATETIME DEFAULT GETDATE()
            )
        END
        """
        
        chats_table = """
        IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Goftino_Chats')
        BEGIN
            CREATE TABLE Goftino_Chats (
                ChatID NVARCHAR(100) PRIMARY KEY,
                UserID NVARCHAR(100) NULL,
                Status NVARCHAR(50),
                UnreadMessages INT DEFAULT 0,
                HasOwner BIT DEFAULT 0,
                AllOperators NVARCHAR(MAX),
                CurrentOwner NVARCHAR(MAX),
                RawData NVARCHAR(MAX),
                CreatedAt DATETIME DEFAULT GETDATE(),
                UpdatedAt DATETIME DEFAULT GETDATE(),
                FOREIGN KEY (UserID) REFERENCES Goftino_Users(UserID) ON DELETE SET NULL
            )
        END
        """
        
        messages_table = """
        IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Goftino_Messages')
        BEGIN
            CREATE TABLE Goftino_Messages (
                MessageID NVARCHAR(100) PRIMARY KEY,
                ChatID NVARCHAR(100),
                UserID NVARCHAR(100) NULL,
                OperatorID NVARCHAR(100) NULL,
                MessageText NVARCHAR(MAX),
                MessageType NVARCHAR(50),
                SenderType NVARCHAR(50),
                SenderID NVARCHAR(100),
                IsSeen BIT DEFAULT 0,
                FileURL NVARCHAR(500),
                FileName NVARCHAR(500),
                FileSize NVARCHAR(50),
                SentAt DATETIME,
                RawData NVARCHAR(MAX),
                CreatedAt DATETIME DEFAULT GETDATE(),
                FOREIGN KEY (ChatID) REFERENCES Goftino_Chats(ChatID) ON DELETE CASCADE,
                FOREIGN KEY (UserID) REFERENCES Goftino_Users(UserID) ON DELETE SET NULL,
                FOREIGN KEY (OperatorID) REFERENCES Goftino_Operators(OperatorID) ON DELETE SET NULL
            )
        END
        """
        
        rag_view = """
        IF OBJECT_ID('vw_RAG_QA_Pairs', 'V') IS NOT NULL
            DROP VIEW vw_RAG_QA_Pairs;
        GO
        
        CREATE VIEW vw_RAG_QA_Pairs AS
        WITH MessagePairs AS (
            SELECT 
                m1.MessageID as QuestionID,
                m1.MessageText as Question,
                m1.SentAt as QuestionTime,
                m1.UserID,
                u.Name as UserName,
                u.Phone as UserPhone,
                m2.MessageID as AnswerID,
                m2.MessageText as Answer,
                m2.SentAt as AnswerTime,
                m2.OperatorID,
                o.Name as OperatorName,
                m1.ChatID,
                c.Status as ChatStatus,
                ROW_NUMBER() OVER (PARTITION BY m1.MessageID ORDER BY m2.SentAt) as AnswerRank
            FROM Goftino_Messages m1
            INNER JOIN Goftino_Messages m2 
                ON m1.ChatID = m2.ChatID 
                AND m2.SentAt > m1.SentAt
                AND m2.SenderType = 'operator'
            INNER JOIN Goftino_Chats c ON m1.ChatID = c.ChatID
            LEFT JOIN Goftino_Users u ON m1.UserID = u.UserID
            LEFT JOIN Goftino_Operators o ON m2.OperatorID = o.OperatorID
            WHERE m1.SenderType = 'user'
                AND m1.MessageType = 'text'
                AND m2.MessageType = 'text'
                AND LEN(m1.MessageText) > 5
                AND LEN(m2.MessageText) > 5
        )
        SELECT 
            QuestionID,
            Question,
            QuestionTime,
            UserID,
            UserName,
            UserPhone,
            AnswerID,
            Answer,
            AnswerTime,
            OperatorID,
            OperatorName,
            ChatID,
            ChatStatus,
            DATEDIFF(SECOND, QuestionTime, AnswerTime) as ResponseTimeSeconds
        FROM MessagePairs
        WHERE AnswerRank = 1;
        """
        
        try:
            self.cursor.execute(users_table)
            self.cursor.execute(operators_table)
            self.cursor.execute(chats_table)
            self.cursor.execute(messages_table)

            for statement in rag_view.split('GO'):
                if statement.strip():
                    self.cursor.execute(statement)
            self.conn.commit()
            logger.info("Tables created successfully")
            return True
        except Exception as e:
            logger.error(f"Error creating tables: {e}")
            return False
    
    def insert_user(self, user_data: UserData) -> bool:
        try:
            if user_data.user_id in self.existing_users:
                return False
            
            sql = """
            INSERT INTO Goftino_Users 
            (UserID, Name, Phone, Email, Avatar, Description, Tags, Metadata,
             IPAddress, Location, Browser, OS, IsBanned, LastURL, LastVisit, 
             FirstVisit, PageView)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            tags = json.dumps(user_data.tags, ensure_ascii=False)
            metadata = json.dumps(user_data.metadata, ensure_ascii=False)
            last_visit = self._parse_datetime(user_data.last_visit)
            first_visit = self._parse_datetime(user_data.first_visit)
            
            self.cursor.execute(sql, (
                user_data.user_id, user_data.name, user_data.phone, user_data.email,
                user_data.avatar, user_data.description, tags, metadata,
                user_data.ip, user_data.location, user_data.browser, user_data.os,
                1 if user_data.is_banned else 0, user_data.last_url, last_visit,
                first_visit, user_data.page_view
            ))
            
            self.existing_users.add(user_data.user_id)
            return True
        except Exception as e:
            logger.error(f"Error inserting user {user_data.user_id}: {e}")
            return False
    
    def insert_operator(self, operator_data: OperatorData) -> bool:
        try:
            if operator_data.id in self.existing_operators:
                return False
            
            sql = """
            INSERT INTO Goftino_Operators (OperatorID, Name, Email, Avatar, IsActive, RawData)
            VALUES (?, ?, ?, ?, ?, ?)
            """
            
            raw_data = operator_data.model_dump_json(exclude_none=True)
            
            self.cursor.execute(sql, (
                operator_data.id, operator_data.name, operator_data.email,
                operator_data.avatar, 1 if operator_data.is_active else 0, raw_data
            ))
            
            self.existing_operators.add(operator_data.id)
            return True
        except Exception as e:
            logger.error(f"Error inserting operator {operator_data.id}: {e}")
            return False
    
    def insert_chat(self, chat_data: ChatData) -> bool:
        try:
            if chat_data.chat_id in self.existing_chats:
                return False
            
            sql = """
            INSERT INTO Goftino_Chats 
            (ChatID, UserID, Status, UnreadMessages, HasOwner, AllOperators, CurrentOwner, RawData)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            has_owner = 1 if chat_data.current_owner else 0
            all_operators = json.dumps(chat_data.all_operators, ensure_ascii=False)
            current_owner = json.dumps(chat_data.current_owner, ensure_ascii=False)
            raw_data = chat_data.model_dump_json(exclude_none=True)
            
            self.cursor.execute(sql, (
                chat_data.chat_id, chat_data.user_id or None, chat_data.chat_status,
                chat_data.unread_messages, has_owner, all_operators, current_owner, raw_data
            ))
            
            self.existing_chats.add(chat_data.chat_id)
            return True
        except Exception as e:
            logger.error(f"Error inserting chat {chat_data.chat_id}: {e}")
            return False
    
    def insert_message(self, message_data: MessageData) -> bool:
        try:
            if message_data.message_id in self.existing_messages:
                return False
            
            sql = """
            INSERT INTO Goftino_Messages 
            (MessageID, ChatID, UserID, OperatorID, MessageText, MessageType, 
             SenderType, SenderID, IsSeen, FileURL, FileName, FileSize, 
             SentAt, RawData)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            sender_type = message_data.sender.get('from', 'user')
            sender_id = message_data.sender.get('id', '')
            
            user_id = None if sender_type == 'operator' else sender_id
            operator_id = sender_id if sender_type == 'operator' else None
            
            sent_at = self._parse_datetime(message_data.date)
            raw_data = message_data.model_dump_json(exclude_none=True)
            
            self.cursor.execute(sql, (
                message_data.message_id, message_data.chat_id, user_id, operator_id,
                message_data.content, message_data.type, sender_type, sender_id,
                1 if message_data.is_seen else 0, message_data.file_url,
                message_data.file_name, message_data.file_size, sent_at, raw_data
            ))
            
            self.existing_messages.add(message_data.message_id)
            return True
        except Exception as e:
            logger.error(f"Error inserting message {message_data.message_id}: {e}")
            return False
    
    def insert_messages_batch(self, messages: List[MessageData]) -> int:
        inserted = 0
        for msg in messages:
            if self.insert_message(msg):
                inserted += 1
        return inserted
    
    def _parse_datetime(self, dt_str: Optional[str]) -> Optional[datetime]:
        if not dt_str:
            return None
        try:
            return datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
        except:
            try:
                return datetime.fromisoformat(dt_str.replace('Z', '+00:00'))
            except:
                logger.warning(f"Invalid date format: {dt_str}")
                return None
    
    def commit(self):
        if self.conn:
            self.conn.commit()
    
    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()
            logger.info("Closed MSSQL connection")


class GoftinoImporter:
    def __init__(self, api_key: str, connection_string: str):
        self.api = GoftinoAPI(api_key)
        self.db = SQLServerManager(connection_string)
        self.stats = Stats()
    
    def initialize(self) -> bool:
        logger.info("Starting initialization...")
        
        if not self.db.connect():
            return False
        
        if not self.db.create_tables():
            return False
        
        logger.info("Initialization completed successfully")
        return True
    
    def import_all_chats(self, max_pages: Optional[int] = None):
        logger.info("Starting chat import process...")
        
        page = 1
        total_chats = 0
        consecutive_errors = 0
        
        while True:
            if max_pages and page > max_pages:
                break
            
            if consecutive_errors >= 3:
                logger.error("Stopping due to 3 consecutive errors")
                break
            
            logger.info(f"Fetching page {page}...")
            
            try:
                chats_response = self.api.get_chats(page=page, limit=50)
                
                if not chats_response or 'data' not in chats_response:
                    logger.warning(f"Page {page} is empty or has errors")
                    consecutive_errors += 1
                    time.sleep(2)
                    continue
                
                consecutive_errors = 0
                
                chats = chats_response.get('data', {}).get('chats', [])
                
                if not chats:
                    logger.info("All chats have been fetched")
                    break
                
                for chat in chats:
                    try:
                        self._process_chat(chat)
                        total_chats += 1
                        self.stats.chats_processed += 1
                        
                        if total_chats % 10 == 0:
                            logger.info(f"Processed {total_chats} chats")
                            self.db.commit()
                        
                    except Exception as e:
                        logger.error(f"Error processing chat {chat.get('chat_id', 'UNKNOWN')}: {e}")
                        self.stats.errors += 1
                    
                    time.sleep(0.1)
            
            except Exception as e:
                logger.error(f"General error on page {page}: {e}")
                consecutive_errors += 1
                time.sleep(2)
                continue
            
            page += 1
        
        self.db.commit()
        
        logger.info(f"""
Import completed successfully
Chats: {self.stats.chats_processed}
Messages: {self.stats.messages_processed}
Users: {self.stats.users_processed}
Operators: {self.stats.operators_processed}
Errors: {self.stats.errors}
        """)
    
    def _process_chat(self, chat: Dict[str, Any]):
        chat_id = chat.get('chat_id', '').strip()
        user_id = chat.get('user_id', '').strip()
        
        if not chat_id:
            logger.warning("Chat without ChatID, skipping")
            return
        
        if user_id:
            user_data_response = self.api.get_user_data(chat_id=chat_id)
            if user_data_response and 'data' in user_data_response:
                try:
                    user_model = UserData(**user_data_response['data'])
                    if self.db.insert_user(user_model):
                        self.stats.users_processed += 1
                except Exception as e:
                    logger.error(f"Error parsing user data: {e}")
                time.sleep(0.05)
            else:
                logger.warning(f"User {user_id} not received from API, creating default record")
                try:
                    default_user = UserData(
                        user_id=user_id,
                        name=chat.get('user_name', f'User_{user_id[:8]}'),
                        description='Created from chat data'
                    )
                    if self.db.insert_user(default_user):
                        self.stats.users_processed += 1
                except Exception as e:
                    logger.error(f"Error creating default user: {e}")
        else:
            logger.info(f"Chat {chat_id} has no UserID")
        
        all_operators = chat.get('all_operators', [])
        for op_id in all_operators:
            if op_id:
                try:
                    operator_model = OperatorData(
                        id=op_id,
                        name=f'Operator_{op_id[:8]}'
                    )
                    if self.db.insert_operator(operator_model):
                        self.stats.operators_processed += 1
                except Exception as e:
                    logger.error(f"Error creating operator: {e}")
        
        try:
            chat_model = ChatData(
                chat_id=chat_id,
                user_id=user_id if user_id else None,
                chat_status=chat.get('chat_status', ''),
                unread_messages=chat.get('unread_messages', 0),
                current_owner=chat.get('current_owner', []),
                all_operators=all_operators
            )
            if not self.db.insert_chat(chat_model):
                logger.info(f"Chat {chat_id} already exists")
                return
        except Exception as e:
            logger.error(f"Error saving chat {chat_id}: {e}")
            return
        
        page = 1
        while True:
            messages_response = self.api.get_chat_data(chat_id=chat_id, page=page, limit=50)
            
            if not messages_response or 'data' not in messages_response:
                break
            
            messages = messages_response.get('data', {}).get('messages', [])
            
            if not messages:
                break
            
            messages_to_insert: List[MessageData] = []
            for message in messages:
                try:
                    msg_model = MessageData(
                        message_id=message.get('message_id', ''),
                        chat_id=chat_id,
                        content=message.get('content', ''),
                        type=message.get('type', 'text'),
                        sender=message.get('sender', {}),
                        is_seen=message.get('is_seen', False),
                        file_url=message.get('file_url', ''),
                        file_name=message.get('file_name', ''),
                        file_size=message.get('file_size', ''),
                        date=message.get('date')
                    )
                    messages_to_insert.append(msg_model)
                except Exception as e:
                    logger.error(f"Error parsing message: {e}")
            
            inserted = self.db.insert_messages_batch(messages_to_insert)
            self.stats.messages_processed += inserted
            
            page += 1
            time.sleep(0.1)
    
    def close(self):
        self.api.close()
        self.db.close()


def load_config() -> Dict[str, Any]:
    config_file = Path("config.json")
    
    if config_file.exists():
        with open(config_file, 'r', encoding='utf-8') as f:
            return json.load(f)
    else:
        default_config: Dict[str, Any] = {
            "goftino_api_key": "YOUR_GOFTINO_API_KEY_HERE",
            "sql_server": {
                "driver": "ODBC Driver 17 for SQL Server",
                "server": "localhost",
                "database": "YOUR_DBName",
                "trusted_connection": "yes",
                "charset": "UTF-8"
            },
            "import_settings": {
                "max_pages": None,
                "delay_between_requests": 0.5
            }
        }
        
        with open(config_file, 'w', encoding='utf-8') as f:
            json.dump(default_config, f, indent=2, ensure_ascii=False)
        
        logger.warning("The config.json file has been created, please fill it")
        return {}


def main():
    print("==========================================")
    print("===== Goftino Chat Importer to RDBMS =====")
    print("==========================================")

    config = load_config()
    if not config:
        input("\nPlease fill the config.json file and run the program again.\nPress Enter to exit...")
        return
    
    sql_config = config['sql_server']
    connection_string = (
        f"DRIVER={{{sql_config['driver']}}};"
        f"SERVER={sql_config['server']};"
        f"DATABASE={sql_config['database']};"
        f"Trusted_Connection={sql_config['trusted_connection']};"
        f"charset={sql_config['charset']}"
    )
    
    importer = GoftinoImporter(
        api_key=config['goftino_api_key'],
        connection_string=connection_string
    )
    
    try:
        if not importer.initialize():
            logger.error("Error during initialization")
            return
        
        max_pages = config['import_settings'].get('max_pages')
        importer.import_all_chats(max_pages=max_pages)
        
        logger.info("Import completed successfully")
        
        print("\n" + "="*50)
        print("For RAG usage, use this view:")
        print("   SELECT * FROM vw_RAG_QA_Pairs")
        print("="*50)
        
    except KeyboardInterrupt:
        logger.warning("\nOperation stopped by user")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        importer.close()
    
    input("\nPress Enter to exit...")


if __name__ == "__main__":
    main()