#!/usr/bin/env python3
import sys

def mapper():
    for line in sys.stdin:
        # 1. Extract words (using split)
        words = line.strip().split()
        for word in words:
            # 2. Filter empty strings (word will not be empty from split())
            if word:
                # 3. Create key-value pair (first_letter_lowercase, word)
                first_letter = word[0].lower()
                print("{0}\t{1}".format(first_letter, word))

if __name__ == "__main__":
    mapper()
