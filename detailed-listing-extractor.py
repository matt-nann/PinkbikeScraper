# pinkbike/detailed-listing-extractor.py
#!/usr/bin/env python3
"""
Pinkbike Property Discovery Scraper with Concurrent Processing (Fixed)
Collects HTML samples and discovers unique properties across all component categories
"""

import cloudscraper
from bs4 import BeautifulSoup
import json
import time
import random
import logging
import os
from typing import Dict, Set, List, Tuple, Optional
from datetime import datetime
from pathlib import Path
import hashlib
from collections import defaultdict, Counter
from dataclasses import dataclass, asdict
import csv
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
import queue

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

@dataclass
class PropertySignature:
    """Represents a unique combination of properties found in a listing"""
    category: str
    properties: frozenset
    sample_count: int = 0
    sample_titles: List[str] = None
    
    def __post_init__(self):
        if self.sample_titles is None:
            self.sample_titles = []

@dataclass
class ListingReference:
    """Reference to a listing for processing"""
    url: str
    title: str
    category: str
    priority: int = 0  # Higher priority = process first

class PinkbikePropertyDiscovery:
    """Discovers unique property patterns across Pinkbike listings with concurrent processing"""
    
    # Categories to scrape - focusing on components
    CATEGORIES = {
        9: "Single Crown Forks",
        8: "Dual Crown Forks", 
        104: "Rear Shocks",
        15: "Brakes",
        12: "Complete Wheels",
        92: "Drivetrain Groupset",
        107: "Seatposts",
        105: "Handlebars",
        19: "Stems",
        106: "Pedals",
        95: "Headsets",
        80: "Saddles",
        16: "Cranks",
        17: "Shifters/Derailleurs",
        91: "Cassettes",
        18: "Chains",
        14: "Tires",
        13: "Hubs",
        96: "Mountain Bike Rims",
        87: "Fork Parts / Springs",
        88: "Rear Shock Parts",
        82: "Seatpost Parts",
        98: "Grips",
        93: "Chain Guides",
        90: "Chain Rings",
        94: "Bottom Brackets",
        97: "Spokes"
    }
    
    def __init__(self, output_dir: str = "pinkbike_samples", max_pages_per_category: int = 10, 
                 samples_per_signature: int = 3, delay_range: Tuple[float, float] = (0.5, 2.0),
                 max_workers: int = 8, detailed_per_category: int = 50):
        self.output_dir = Path(output_dir)
        self.max_pages = max_pages_per_category
        self.samples_per_signature = samples_per_signature
        self.delay_range = delay_range
        self.max_workers = max_workers
        self.detailed_per_category = detailed_per_category
        
        # Create output directories
        self.html_dir = self.output_dir / "html_samples"
        self.detailed_dir = self.output_dir / "detailed_samples"
        self.reports_dir = self.output_dir / "reports"
        self.html_dir.mkdir(parents=True, exist_ok=True)
        self.detailed_dir.mkdir(parents=True, exist_ok=True)
        self.reports_dir.mkdir(parents=True, exist_ok=True)
        
        # Thread-safe data structures
        self.property_signatures: Dict[str, PropertySignature] = {}
        self.all_properties: Set[str] = set()
        self.category_stats: Dict[str, Dict] = defaultdict(dict)
        self.collected_urls: Set[str] = set()
        
        # Threading
        self.data_lock = Lock()
        self.session_lock = Lock()
        
        # Session pool for concurrent requests
        self.session_pool = []
        self.session_counter = 0
        self._initialize_sessions()
    
    def _initialize_sessions(self):
        """Initialize multiple scraper sessions for concurrent processing"""
        for i in range(self.max_workers):
            scraper = cloudscraper.create_scraper(
                browser={'browser': 'chrome', 'platform': 'windows', 'desktop': True}
            )
            scraper.headers.update({
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'en-US,en;q=0.9',
                'User-Agent': f'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (Worker-{i})'
            })
            self.session_pool.append(scraper)
    
    def _get_session(self):
        """Get a session from the pool in a thread-safe way"""
        with self.session_lock:
            session = self.session_pool[self.session_counter % len(self.session_pool)]
            self.session_counter += 1
            return session
    
    def discover_properties(self):
        """Main discovery process with concurrent processing"""
        logger.info(f"Starting property discovery across {len(self.CATEGORIES)} categories")
        logger.info(f"Using {self.max_workers} concurrent workers")
        
        start_time = time.time()
        total_processed = 0
        
        try:
            # Phase 1: Collect listing references from all categories
            logger.info("\n📋 PHASE 1: Collecting listing references...")
            listing_refs = self._collect_all_listing_references()
            
            if not listing_refs:
                logger.error("No listings found to process")
                return
            
            logger.info(f"Found {len(listing_refs)} total listings to process")
            
            # Phase 2: Process listings concurrently
            logger.info("\n🔄 PHASE 2: Processing listings concurrently...")
            total_processed = self._process_listings_concurrent(listing_refs)
            
        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        except Exception as e:
            logger.error(f"Discovery error: {e}")
            import traceback
            traceback.print_exc()
        
        duration = time.time() - start_time
        logger.info(f"\n🎉 Discovery complete!")
        logger.info(f"Total listings processed: {total_processed}")
        logger.info(f"Total time: {duration:.1f} seconds")
        logger.info(f"Unique property signatures found: {len(self.property_signatures)}")
        
        # Generate final reports
        self._generate_final_reports()
    
    def _collect_all_listing_references(self) -> List[ListingReference]:
        """Collect listing references from all categories first"""
        all_refs = []
        
        for category_id, category_name in self.CATEGORIES.items():
            logger.info(f"  Collecting from: {category_name}")
            
            try:
                refs = self._collect_category_listing_refs(category_id, category_name)
                all_refs.extend(refs)
                logger.info(f"    Found {len(refs)} listings")
                
                # Small delay between categories
                time.sleep(random.uniform(1, 2))
                
            except Exception as e:
                logger.error(f"Error collecting from {category_name}: {e}")
                continue
        
        # Sort by priority (high-value components first)
        priority_categories = ['Single Crown Forks', 'Dual Crown Forks', 'Rear Shocks', 'Complete Wheels', 'Drivetrain Groupset']
        
        def get_priority(ref):
            if ref.category in priority_categories:
                return priority_categories.index(ref.category)
            return len(priority_categories)
        
        all_refs.sort(key=get_priority)
        return all_refs
    
    def _collect_category_listing_refs(self, category_id: int, category_name: str) -> List[ListingReference]:
        """Collect listing references from a single category"""
        refs = []
        base_url = f"https://www.pinkbike.com/buysell/list/?category={category_id}"
        
        # Use first session for page collection
        scraper = self.session_pool[0]
        
        for page in range(1, self.max_pages + 1):
            try:
                url = f"{base_url}&page={page}" if page > 1 else base_url
                
                response = scraper.get(url, timeout=30)
                if response.status_code != 200:
                    break
                
                page_refs = self._extract_listing_refs_from_page(response.text, category_name)
                
                if not page_refs:
                    break
                
                refs.extend(page_refs)
                
                # Delay between page requests
                time.sleep(random.uniform(0.5, 1.5))
                
            except Exception as e:
                logger.warning(f"Error on page {page} for {category_name}: {e}")
                break
        
        return refs
    
    def _extract_listing_refs_from_page(self, html_content: str, category: str) -> List[ListingReference]:
        """Extract listing references from category page HTML"""
        soup = BeautifulSoup(html_content, 'html.parser')
        refs = []
        
        # Find listing containers
        listings = soup.find_all('div', class_='bsitem')
        
        for listing in listings:
            try:
                # Extract title and URL
                title_link = listing.find('a', style=lambda x: x and 'font-size: 18px' in x and 'font-weight:bold' in x)
                if not title_link:
                    continue
                
                title = title_link.get_text(strip=True)
                href = title_link.get('href', '')
                
                if not href:
                    continue
                
                url = f"https://www.pinkbike.com{href}" if href.startswith('/') else href
                
                # Skip if already collected
                if url in self.collected_urls:
                    continue
                
                refs.append(ListingReference(
                    url=url,
                    title=title,
                    category=category
                ))
                
            except Exception as e:
                logger.debug(f"Error extracting listing ref: {e}")
                continue
        
        return refs
    
    def _process_listings_concurrent(self, listing_refs: List[ListingReference]) -> int:
        """Process listings using concurrent workers"""
        total_processed = 0
        failed_count = 0
        progress_count = 0
        
        def process_listing_batch(ref_batch):
            """Worker function to process a batch of listings"""
            batch_processed = 0
            
            for ref in ref_batch:
                try:
                    # Get session for this worker
                    session = self._get_session()
                    
                    success = self._process_single_listing(ref, session)
                    if success:
                        batch_processed += 1
                        
                        with self.data_lock:
                            self.collected_urls.add(ref.url)
                    
                    # Add delay to avoid overwhelming the server
                    time.sleep(random.uniform(*self.delay_range))
                    
                except Exception as e:
                    logger.debug(f"Error processing {ref.url}: {e}")
                    continue
            
            return batch_processed
        
        # Split listings into batches for workers
        batch_size = max(1, len(listing_refs) // self.max_workers)
        batches = [listing_refs[i:i + batch_size] for i in range(0, len(listing_refs), batch_size)]
        
        logger.info(f"Processing {len(listing_refs)} listings in {len(batches)} batches using {self.max_workers} workers")
        
        # Process batches concurrently
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            future_to_batch = {executor.submit(process_listing_batch, batch): i for i, batch in enumerate(batches)}
            
            for future in as_completed(future_to_batch):
                try:
                    batch_processed = future.result()
                    total_processed += batch_processed
                    progress_count += 1
                    
                    # Progress update
                    progress = (progress_count / len(batches)) * 100
                    logger.info(f"Progress: {progress:.1f}% - Processed: {total_processed} listings")
                    
                except Exception as e:
                    logger.error(f"Worker batch failed: {e}")
                    failed_count += 1
        
        logger.info(f"Concurrent processing complete: {total_processed} processed, {failed_count} failed")
        return total_processed
    
    def _process_single_listing(self, ref: ListingReference, session) -> bool:
        """Process a single listing with the given session"""
        try:
            response = session.get(ref.url, timeout=30)
            if response.status_code != 200:
                return False
            
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # Extract properties
            properties = self._extract_properties(soup)
            if not properties:
                return False
            
            # Thread-safe data updates
            with self.data_lock:
                # Create property signature
                prop_signature = frozenset(properties)
                signature_key = f"{ref.category}::{hash(prop_signature)}"
                
                # Track signature
                if signature_key not in self.property_signatures:
                    self.property_signatures[signature_key] = PropertySignature(
                        category=ref.category,
                        properties=prop_signature,
                        sample_titles=[]
                    )
                
                signature = self.property_signatures[signature_key]
                signature.sample_count += 1
                
                # Save HTML sample if needed
                if len(signature.sample_titles) < self.samples_per_signature:
                    signature.sample_titles.append(ref.title)
                    self._save_html_sample(response.text, ref.url, ref.category, signature_key, ref.title)
                
                # Save detailed sample if it's a valuable listing
                if self._should_save_detailed(ref, signature):
                    self._save_detailed_sample(response.text, ref.url, ref.category, ref.title)
                
                # Update global tracking
                self.all_properties.update(properties)
                
                # Update category stats
                if 'property_counts' not in self.category_stats[ref.category]:
                    self.category_stats[ref.category]['property_counts'] = Counter()
                
                self.category_stats[ref.category]['property_counts'].update(properties)
            
            return True
            
        except Exception as e:
            logger.debug(f"Error processing {ref.url}: {e}")
            return False
    
    def _should_save_detailed(self, ref: ListingReference, signature: PropertySignature) -> bool:
        """Determine if we should save this as a detailed sample"""
        # Save detailed samples for listings with rich property sets
        if len(signature.properties) >= 5:  # Rich property set
            try:
                category_dir = self.detailed_dir / ref.category.replace('/', '_')
                category_detailed_count = len(list(category_dir.glob("*.html"))) if category_dir.exists() else 0
                return category_detailed_count < self.detailed_per_category
            except:
                return False
        return False
    
    def _extract_properties(self, soup: BeautifulSoup) -> Set[str]:
        """Extract all property names from a listing"""
        properties = set()
        
        # Extract from details columns
        details_columns = soup.find_all('div', class_='buysell-details-column')
        for column in details_columns:
            lines = str(column).split('<br/>')
            for line in lines:
                line_soup = BeautifulSoup(line, 'html.parser')
                line_text = line_soup.get_text(strip=True)
                
                if ':' in line_text:
                    key = line_text.split(':', 1)[0]
                    # Clean up key
                    key = BeautifulSoup(key, 'html.parser').get_text(strip=True)
                    if key and len(key) < 100:  # Reasonable property name length
                        properties.add(key)
        
        return properties
    
    def _save_html_sample(self, html_content: str, url: str, category: str, signature_key: str, title: str):
        """Save HTML sample for analysis"""
        try:
            # Create category directory
            category_dir = self.html_dir / category.replace('/', '_')
            category_dir.mkdir(exist_ok=True)
            
            # Create filename
            safe_title = "".join(c for c in title if c.isalnum() or c in (' ', '-', '_')).strip()[:50]
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")  # Include microseconds for uniqueness
            filename = f"{safe_title}_{timestamp}.html"
            
            file_path = category_dir / filename
            
            # Save HTML with metadata
            metadata = {
                'url': url,
                'category': category,
                'signature_key': signature_key,
                'title': title,
                'collected_at': datetime.now().isoformat(),
                'sample_type': 'basic'
            }
            
            html_with_metadata = f"""<!--
METADATA: {json.dumps(metadata, indent=2)}
-->
{html_content}
"""
            
            with open(file_path, 'w', encoding='utf-8') as f:
                f.write(html_with_metadata)
                
        except Exception as e:
            logger.debug(f"Error saving HTML sample: {e}")
    
    def _save_detailed_sample(self, html_content: str, url: str, category: str, title: str):
        """Save detailed HTML sample with rich properties"""
        try:
            # Create category directory
            category_dir = self.detailed_dir / category.replace('/', '_')
            category_dir.mkdir(exist_ok=True)
            
            # Create filename
            safe_title = "".join(c for c in title if c.isalnum() or c in (' ', '-', '_')).strip()[:50]
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
            filename = f"detailed_{safe_title}_{timestamp}.html"
            
            file_path = category_dir / filename
            
            # Save HTML with metadata
            metadata = {
                'url': url,
                'category': category,
                'title': title,
                'collected_at': datetime.now().isoformat(),
                'sample_type': 'detailed'
            }
            
            html_with_metadata = f"""<!--
METADATA: {json.dumps(metadata, indent=2)}
-->
{html_content}
"""
            
            with open(file_path, 'w', encoding='utf-8') as f:
                f.write(html_with_metadata)
                
        except Exception as e:
            logger.debug(f"Error saving detailed sample: {e}")
    
    def _generate_final_reports(self):
        """Generate comprehensive analysis reports"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        logger.info("📊 Generating analysis reports...")
        
        try:
            # 1. Property Signatures Report
            self._generate_signatures_report(timestamp)
            
            # 2. Property Frequency Report  
            self._generate_property_frequency_report(timestamp)
            
            # 3. Category Analysis Report
            self._generate_category_analysis_report(timestamp)
            
            # 4. Discovery Summary Report
            self._generate_discovery_summary(timestamp)
            
            # 5. Scraper Improvement Suggestions
            self._generate_scraper_suggestions(timestamp)
            
            logger.info(f"✅ Reports generated in {self.reports_dir}")
        except Exception as e:
            logger.error(f"Error generating reports: {e}")
    
    def _generate_signatures_report(self, timestamp: str):
        """Generate detailed property signatures report"""
        signatures_data = []
        
        for sig_key, signature in self.property_signatures.items():
            signatures_data.append({
                'signature_key': sig_key,
                'category': signature.category,
                'properties': sorted(list(signature.properties)),
                'property_count': len(signature.properties),
                'sample_count': signature.sample_count,
                'sample_titles': signature.sample_titles
            })
        
        # Sort by category then by property count
        signatures_data.sort(key=lambda x: (x['category'], -x['property_count']))
        
        # Save JSON report
        json_file = self.reports_dir / f"property_signatures_{timestamp}.json"
        with open(json_file, 'w') as f:
            json.dump(signatures_data, f, indent=2)
        
        logger.info(f"✅ Property signatures report saved: {json_file.name}")
    
    def _generate_property_frequency_report(self, timestamp: str):
        """Generate property frequency analysis"""
        all_property_counts = Counter()
        
        for category, stats in self.category_stats.items():
            if 'property_counts' in stats:
                all_property_counts.update(stats['property_counts'])
        
        frequency_data = [
            {
                'property': prop,
                'frequency': count,
                'categories': [cat for cat, stats in self.category_stats.items() 
                              if 'property_counts' in stats and prop in stats['property_counts']]
            }
            for prop, count in all_property_counts.most_common()
        ]
        
        json_file = self.reports_dir / f"property_frequency_{timestamp}.json"
        with open(json_file, 'w') as f:
            json.dump(frequency_data, f, indent=2)
        
        logger.info(f"✅ Property frequency report saved: {json_file.name}")
    
    def _generate_category_analysis_report(self, timestamp: str):
        """Generate per-category analysis"""
        category_analysis = {}
        
        for category in self.category_stats:
            # Get signatures for this category
            category_signatures = [
                sig for sig in self.property_signatures.values() 
                if sig.category == category
            ]
            
            unique_properties = set()
            for sig in category_signatures:
                unique_properties.update(sig.properties)
            
            category_analysis[category] = {
                'unique_signatures': len(category_signatures),
                'unique_properties': sorted(list(unique_properties)),
                'property_count': len(unique_properties),
                'total_samples': sum(sig.sample_count for sig in category_signatures),
                'most_common_properties': [
                    {'property': prop, 'count': count}
                    for prop, count in self.category_stats[category].get('property_counts', Counter()).most_common(10)
                ]
            }
        
        json_file = self.reports_dir / f"category_analysis_{timestamp}.json"
        with open(json_file, 'w') as f:
            json.dump(category_analysis, f, indent=2)
        
        logger.info(f"✅ Category analysis report saved: {json_file.name}")
    
    def _generate_discovery_summary(self, timestamp: str):
        """Generate high-level discovery summary"""
        summary = {
            'discovery_completed_at': datetime.now().isoformat(),
            'total_categories': len(self.CATEGORIES),
            'categories_processed': len(self.category_stats),
            'total_listings_processed': len(self.collected_urls),
            'unique_property_signatures': len(self.property_signatures),
            'total_unique_properties': len(self.all_properties),
            'all_properties_found': sorted(list(self.all_properties)),
            'categories_overview': {
                cat: {
                    'signatures': len([s for s in self.property_signatures.values() if s.category == cat]),
                    'unique_properties': len(set().union(*[s.properties for s in self.property_signatures.values() if s.category == cat]) if [s for s in self.property_signatures.values() if s.category == cat] else set())
                }
                for cat in self.category_stats.keys()
            }
        }
        
        json_file = self.reports_dir / f"discovery_summary_{timestamp}.json"
        with open(json_file, 'w') as f:
            json.dump(summary, f, indent=2)
        
        # Human-readable summary
        txt_file = self.reports_dir / f"discovery_summary_{timestamp}.txt"
        with open(txt_file, 'w') as f:
            f.write("PINKBIKE PROPERTY DISCOVERY SUMMARY\n")
            f.write("="*50 + "\n\n")
            f.write(f"Discovery completed: {summary['discovery_completed_at']}\n")
            f.write(f"Total listings processed: {summary['total_listings_processed']}\n")
            f.write(f"Unique property signatures: {summary['unique_property_signatures']}\n")
            f.write(f"Total unique properties: {summary['total_unique_properties']}\n\n")
            
            f.write("CATEGORIES PROCESSED:\n")
            f.write("-" * 30 + "\n")
            for cat, overview in summary['categories_overview'].items():
                f.write(f"{cat}:\n")
                f.write(f"  - Signatures: {overview['signatures']}\n")
                f.write(f"  - Unique properties: {overview['unique_properties']}\n\n")
            
            f.write("ALL PROPERTIES DISCOVERED:\n")
            f.write("-" * 30 + "\n")
            for prop in summary['all_properties_found']:
                f.write(f"- {prop}\n")
        
        logger.info(f"✅ Discovery summary saved: {json_file.name}")
    
    def _generate_scraper_suggestions(self, timestamp: str):
        """Generate suggestions for improving the scraper based on discovered properties"""
        suggestions = {
            'timestamp': timestamp,
            'suggested_component_mappings': {},
            'common_properties': [],
            'category_specific_properties': {},
            'recommended_data_structure': {}
        }
        
        # Find most common properties (these should be in base class)
        all_counts = Counter()
        for stats in self.category_stats.values():
            if 'property_counts' in stats:
                all_counts.update(stats['property_counts'])
        
        # Properties that appear in 80%+ of categories are "common"
        min_categories = max(1, len(self.category_stats) * 0.8)
        common_props = [prop for prop, count in all_counts.items() 
                       if len([cat for cat, stats in self.category_stats.items() 
                              if 'property_counts' in stats and prop in stats['property_counts']]) >= min_categories]
        
        suggestions['common_properties'] = common_props
        
        # Category-specific property mappings
        for category, stats in self.category_stats.items():
            if 'property_counts' not in stats:
                continue
            
            category_props = set(stats['property_counts'].keys())
            specific_props = category_props - set(common_props)
            
            suggestions['category_specific_properties'][category] = list(specific_props)
            
            # Create mapping suggestions
            mapping = {}
            for prop in specific_props:
                # Convert to snake_case key
                key = prop.lower().replace(' ', '_').replace('/', '_').replace('-', '_')
                key = ''.join(c for c in key if c.isalnum() or c == '_')
                mapping[key] = prop
            
            suggestions['suggested_component_mappings'][category] = mapping
        
        json_file = self.reports_dir / f"scraper_suggestions_{timestamp}.json"
        with open(json_file, 'w') as f:
            json.dump(suggestions, f, indent=2)
        
        logger.info(f"✅ Scraper improvement suggestions saved: {json_file.name}")

def main():
    """Run the property discovery process"""
    print("🕵️ Pinkbike Property Discovery Scraper (Concurrent)")
    print("="*60)
    
    # Configuration
    output_dir = input("Output directory (default: pinkbike_samples): ").strip() or "pinkbike_samples"
    max_pages = int(input("Max pages per category (default: 3): ") or "3")
    samples_per_sig = int(input("HTML samples per signature (default: 3): ") or "3")
    max_workers = int(input("Concurrent workers (default: 6): ") or "6")
    detailed_per_cat = int(input("Detailed samples per category (default: 25): ") or "25")
    
    print(f"\n🎯 Configuration:")
    print(f"- Output directory: {output_dir}")
    print(f"- Max pages per category: {max_pages}")
    print(f"- Samples per signature: {samples_per_sig}")
    print(f"- Concurrent workers: {max_workers}")
    print(f"- Detailed samples per category: {detailed_per_cat}")
    print(f"- Categories to process: {len(PinkbikePropertyDiscovery.CATEGORIES)}")
    
    confirm = input(f"\nProceed with discovery? (y/n): ").lower()
    if confirm != 'y':
        print("Discovery cancelled.")
        return
    
    # Initialize and run discovery
    discoverer = PinkbikePropertyDiscovery(
        output_dir=output_dir,
        max_pages_per_category=max_pages,
        samples_per_signature=samples_per_sig,
        max_workers=max_workers,
        detailed_per_category=detailed_per_cat
    )
    
    try:
        discoverer.discover_properties()
    except KeyboardInterrupt:
        print("\n\n⏸️ Discovery interrupted by user")
        print("Generating reports for data collected so far...")
        discoverer._generate_final_reports()
    except Exception as e:
        print(f"\n❌ Discovery failed: {e}")
        import traceback
        traceback.print_exc()
        return
    
    print(f"\n🎉 Discovery complete! Check {output_dir} for:")
    print(f"  📁 html_samples/ - Basic HTML samples organized by category")
    print(f"  📁 detailed_samples/ - Detailed listings with rich properties") 
    print(f"  📊 reports/ - Analysis reports and property discoveries")
    print(f"  💡 scraper_suggestions_*.json - Recommendations for improving your scraper")

if __name__ == "__main__":
    main()