import os
import urllib.request
import time

def download_book(book_id, folder):
    # Try different URL patterns for Project Gutenberg
    urls = [
        "https://www.gutenberg.org/files/{0}/{0}-0.txt".format(book_id),
        "https://www.gutenberg.org/cache/epub/{0}/pg{0}.txt".format(book_id),
        "https://www.gutenberg.org/ebooks/{0}.txt.utf-8".format(book_id)
    ]
    
    for url in urls:
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req, timeout=10) as response:
                if response.status == 200:
                    data = response.read().decode('utf-8')
                    # Clean up filename (remove metadata if possible, but keeping it simple for now)
                    file_path = os.path.join(folder, "book_{0}.txt".format(book_id))
                    with open(file_path, "w", encoding="utf-8") as f:
                        f.write(data)
                    print("Successfully downloaded book ID: {0}".format(book_id))
                    return True
        except Exception as e:
            continue
    
    print("Failed to download book ID: {0}".format(book_id))
    return False

def main():
    # Use /tmp/library for simplicity inside Docker
    folder = "/tmp/library"
    if not os.path.exists(folder):
        os.makedirs(folder)
        print("Created folder: {0}".format(folder))
    
    # Original + Additional + 10 More
    book_ids = [
        1342, 1513, 2701, 84, 145, 37106, 11, 1661, 1952, 8492, 43, 345, 41, 16389, 120,
        1260, 1400, 25344, 2554, 2591, 76, 74, 98, 161, 20203
    ]
    
    print("Starting download of {0} books...".format(len(book_ids)))
    for b_id in book_ids:
        download_book(b_id, folder)
        time.sleep(1) # Be nice to Gutenberg servers

if __name__ == "__main__":
    main()
