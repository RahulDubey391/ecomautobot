import re
from typing import List, Dict, Tuple

class PromptCompressor:
    """
    Token optimization pipeline that reduces input token volume by stripping
    unnecessary tokens, repeated whitespaces, syntactic filler, and normalizing markdown.
    """

    FILLER_PATTERNS = [
        re.compile(r"\b(please note that|kindly be advised that|in order to|as a matter of fact)\b", re.IGNORECASE),
        re.compile(r"\b(feel free to|let me know if you need anything else|thank you very much)\b", re.IGNORECASE),
    ]

    def __init__(self, aggressive_whitespace: bool = True):
        self.aggressive_whitespace = aggressive_whitespace

    def normalize_whitespace(self, text: str) -> str:
        # Collapse multiple spaces and excessive newlines into concise structure
        text = re.sub(r"[ \t]+", " ", text)
        text = re.sub(r"\n{3,}", "\n\n", text)
        return text.strip()

    def strip_fluff(self, text: str) -> str:
        for pattern in self.FILLER_PATTERNS:
            text = pattern.sub("", text)
        return self.normalize_whitespace(text)

    def compress_messages(self, messages: List[Dict[str, str]]) -> Tuple[List[Dict[str, str]], int, int]:
        """
        Compresses chat completion messages array.
        Returns: (compressed_messages, original_estimated_tokens, compressed_estimated_tokens)
        """
        compressed = []
        orig_chars = 0
        comp_chars = 0

        for msg in messages:
            content = msg.get("content", "")
            orig_chars += len(content)
            
            # Apply compression pipeline
            clean_content = content
            if msg.get("role") != "system":
                clean_content = self.strip_fluff(clean_content)
            if self.aggressive_whitespace:
                clean_content = self.normalize_whitespace(clean_content)
            
            comp_chars += len(clean_content)
            compressed.append({
                "role": msg["role"],
                "content": clean_content
            })

        # Standard approximation: 1 token ~ 4 characters in English
        orig_tokens = max(1, orig_chars // 4)
        comp_tokens = max(1, comp_chars // 4)
        return compressed, orig_tokens, comp_tokens
